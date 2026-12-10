CLASS ltcl_user DEFINITION
  FOR TESTING
  RISK LEVEL CRITICAL
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS:
      c_abap_user TYPE sy-uname VALUE 'ABAPGIT_TEST',
      c_git_user  TYPE string VALUE 'abapgit_tester',
      c_repo_url  TYPE string VALUE 'https://github.com/abapGit/abapGit'.

    DATA:
      mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    METHODS:
      set_get_settings   FOR TESTING RAISING zcx_abapgit_exception,
      teardown RAISING zcx_abapgit_exception.

ENDCLASS.

CLASS ltcl_user IMPLEMENTATION.

  METHOD set_get_settings.

    DATA: ls_settings TYPE zcl_abapgit_persistence_ortec=>ty_user_settings.

    ls_settings-use_user_branch = abap_true.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_settings( ls_settings ).

    FREE mi_user.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    ls_settings = mi_user->get_settings( ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_settings-use_user_branch
      exp = abap_true ).

  ENDMETHOD.

  METHOD teardown.
    " Delete test user settings
    zcl_abapgit_persistence_db=>get_instance( )->delete(
      iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
      iv_value = c_abap_user ).
    CALL FUNCTION 'DB_COMMIT'.
  ENDMETHOD.
ENDCLASS.

CLASS ltd_user_record DEFINITION FOR TESTING FINAL.

  PUBLIC SECTION.
    INTERFACES zif_abapgit_user_record.

ENDCLASS.

CLASS ltd_user_record IMPLEMENTATION.

  METHOD zif_abapgit_user_record~get_name.
    rv_name = |Name of { iv_username }|.
  ENDMETHOD.

  METHOD zif_abapgit_user_record~get_email.
    CLEAR rv_email.
  ENDMETHOD.

  METHOD zif_abapgit_user_record~get_title.
    CLEAR rv_title.
  ENDMETHOD.

ENDCLASS.

CLASS ltcl_serial_batch_setting DEFINITION
  FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS:
      c_abap_user TYPE sy-uname VALUE 'ABAPGIT_TEST',
      c_abap_user_b TYPE sy-uname VALUE 'ABAPGIT_TSTB',
      c_url_a       TYPE string VALUE 'https://test-serial-batch-a.example.com/repo.git',
      c_url_b       TYPE string VALUE 'https://test-serial-batch-b.example.com/repo.git',
      c_cache_url_a TYPE string VALUE 'https://test-cache-a.example.com/repo.git',
      c_cache_url_b TYPE string VALUE 'https://test-cache-b.example.com/repo.git'.

    METHODS:
      roundtrip_set_then_get FOR TESTING RAISING zcx_abapgit_exception,
      default_off_unknown_url FOR TESTING RAISING zcx_abapgit_exception,
      repo_a_on_repo_b_off_isolated FOR TESTING RAISING zcx_abapgit_exception,
      cache_roundtrip_set_get FOR TESTING RAISING zcx_abapgit_exception,
      cache_default_off FOR TESTING RAISING zcx_abapgit_exception,
      cache_repo_isolated FOR TESTING RAISING zcx_abapgit_exception,
      shared_settings_cross_user FOR TESTING RAISING zcx_abapgit_exception,
      serial_stats_remain_personal FOR TESTING RAISING zcx_abapgit_exception,
      serial_stats_roundtrip FOR TESTING RAISING zcx_abapgit_exception,
      user_branch_roundtrip FOR TESTING RAISING zcx_abapgit_exception,
      user_settings_roundtrip FOR TESTING RAISING zcx_abapgit_exception,
      current_user_is_singleton FOR TESTING RAISING zcx_abapgit_exception,
      other_user_new_instance FOR TESTING RAISING zcx_abapgit_exception,
      db_explanation_sets_value FOR TESTING RAISING zcx_abapgit_exception,
      db_explanation_without_value FOR TESTING RAISING zcx_abapgit_exception,
      setup,
      teardown RAISING zcx_abapgit_exception.

    " Snapshot of the live shared repository configuration record, which
    " these tests modify. Restored in TEARDOWN so real repository settings
    " (e.g. the cache flag of a productive repository) survive a test run.
    DATA mv_shared_xml     TYPE string.
    DATA mv_shared_existed TYPE abap_bool.

ENDCLASS.

CLASS ltcl_serial_batch_setting IMPLEMENTATION.

  METHOD roundtrip_set_then_get.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_use_serial_batch(
      iv_url              = c_url_a
      iv_use_serial_batch = abap_true ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_batch( c_url_a )
      exp = abap_true ).

  ENDMETHOD.

  METHOD default_off_unknown_url.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_batch( 'https://never-configured.example.com/repo.git' )
      exp = abap_false ).

  ENDMETHOD.

  METHOD repo_a_on_repo_b_off_isolated.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_use_serial_batch(
      iv_url              = c_url_a
      iv_use_serial_batch = abap_true ).
    mi_user->set_repo_use_serial_batch(
      iv_url              = c_url_b
      iv_use_serial_batch = abap_false ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_batch( c_url_a )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_batch( c_url_b )
      exp = abap_false ).

  ENDMETHOD.

  METHOD cache_roundtrip_set_get.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_use_cache(
      iv_url       = c_cache_url_a
      iv_use_cache = abap_true ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_cache( c_cache_url_a )
      exp = abap_true ).

  ENDMETHOD.


  METHOD cache_default_off.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_cache( 'https://never-configured-cache.example.com/repo.git' )
      exp = abap_false ).

  ENDMETHOD.


  METHOD cache_repo_isolated.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_use_cache(
      iv_url       = c_cache_url_a
      iv_use_cache = abap_true ).
    mi_user->set_repo_use_cache(
      iv_url       = c_cache_url_b
      iv_use_cache = abap_false ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_cache( c_cache_url_a )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_cache( c_cache_url_b )
      exp = abap_false ).

  ENDMETHOD.

  METHOD shared_settings_cross_user.

    DATA lo_user_a TYPE REF TO zcl_abapgit_persistence_ortec.
    DATA lo_user_b TYPE REF TO zcl_abapgit_persistence_ortec.

    lo_user_a = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    lo_user_b = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user_b ).

    lo_user_a->set_repo_use_cache(
      iv_url       = c_cache_url_a
      iv_use_cache = abap_true ).
    lo_user_a->set_repo_use_serial_batch(
      iv_url              = c_cache_url_a
      iv_use_serial_batch = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lo_user_b->get_repo_use_cache( to_upper( c_cache_url_a ) )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_user_b->get_repo_use_serial_batch( c_cache_url_a )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_user_b->get_repo_use_cache( c_cache_url_b )
      exp = abap_false ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_user_b->get_repo_use_serial_batch( c_cache_url_b )
      exp = abap_false ).

  ENDMETHOD.

  METHOD serial_stats_remain_personal.

    DATA lo_user_a TYPE REF TO zcl_abapgit_persistence_ortec.
    DATA lo_user_b TYPE REF TO zcl_abapgit_persistence_ortec.

    lo_user_a = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    lo_user_b = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user_b ).

    lo_user_a->set_repo_use_serial_stats(
      iv_url              = c_url_a
      iv_use_serial_stats = abap_true ).
    lo_user_b->set_repo_use_serial_stats(
      iv_url              = c_url_a
      iv_use_serial_stats = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = lo_user_a->get_repo_use_serial_stats( c_url_a )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lo_user_b->get_repo_use_serial_stats( c_url_a )
      exp = abap_false ).

  ENDMETHOD.


  METHOD serial_stats_roundtrip.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_use_serial_stats(
      iv_url               = c_url_a
      iv_use_serial_stats  = abap_true ).
    mi_user->set_repo_use_serial_stats(
      iv_url               = c_url_b
      iv_use_serial_stats  = abap_false ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_stats( c_url_a )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_stats( c_url_b )
      exp = abap_false ).
    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_use_serial_stats( 'https://never-configured-stats.example.com/repo.git' )
      exp = abap_false ).

  ENDMETHOD.

  METHOD user_branch_roundtrip.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    mi_user->set_repo_user_branch(
      iv_url    = c_url_a
      iv_branch = 'refs/heads/first' ).
    " second write hits the already existing per-user repo config row
    mi_user->set_repo_user_branch(
      iv_url    = to_upper( c_url_a )
      iv_branch = 'refs/heads/second' ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_repo_user_branch( c_url_a )
      exp = 'refs/heads/second' ).
    cl_abap_unit_assert=>assert_initial( mi_user->get_repo_user_branch( c_url_b ) ).

  ENDMETHOD.

  METHOD user_settings_roundtrip.

    DATA mi_user TYPE REF TO zcl_abapgit_persistence_ortec.
    DATA ls_settings TYPE zcl_abapgit_persistence_ortec=>ty_user_settings.

    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    cl_abap_unit_assert=>assert_initial( mi_user->get_settings( ) ).

    ls_settings-use_user_branch = abap_true.
    mi_user->set_settings( ls_settings ).

    FREE mi_user.
    mi_user = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_equals(
      act = mi_user->get_settings( )-use_user_branch
      exp = abap_true ).

  ENDMETHOD.

  METHOD current_user_is_singleton.

    " Read-only: the current user's own record is only read, never written
    DATA(lo_first) = zcl_abapgit_persistence_ortec=>get_instance( ).
    DATA(lo_second) = zcl_abapgit_persistence_ortec=>get_instance( sy-uname ).

    cl_abap_unit_assert=>assert_bound( lo_first ).
    cl_abap_unit_assert=>assert_true( xsdbool( lo_first = lo_second ) ).

  ENDMETHOD.

  METHOD other_user_new_instance.

    DATA(lo_first) = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).
    DATA(lo_second) = zcl_abapgit_persistence_ortec=>get_instance( c_abap_user ).

    cl_abap_unit_assert=>assert_false( xsdbool( lo_first = lo_second ) ).

  ENDMETHOD.

  METHOD db_explanation_sets_value.

    TYPES: BEGIN OF ty_explanation,
             value TYPE string,
           END OF ty_explanation.
    DATA ls_explanation TYPE ty_explanation.
    DATA lv_descr TYPE string.
    DATA li_null TYPE REF TO zif_abapgit_user_record.

    zcl_abapgit_env_injector=>set_user_record( NEW ltd_user_record( ) ).

    zcl_abapgit_persistence_ortec=>get_instance( c_abap_user )->get_db_explanation(
      EXPORTING is_data        = VALUE #( type = zcl_abapgit_persistence_ortec=>c_type_ortec value = c_abap_user )
      CHANGING  cv_descr       = lv_descr
                cs_explanation = ls_explanation ).

    zcl_abapgit_env_injector=>set_user_record( li_null ).

    cl_abap_unit_assert=>assert_equals( act = lv_descr exp = 'ORTEC User Settings' ).
    cl_abap_unit_assert=>assert_equals( act = ls_explanation-value exp = |Name of { c_abap_user }| ).

  ENDMETHOD.

  METHOD db_explanation_without_value.

    TYPES: BEGIN OF ty_explanation,
             other TYPE string,
           END OF ty_explanation.
    DATA ls_explanation TYPE ty_explanation.
    DATA lv_descr TYPE string.

    zcl_abapgit_persistence_ortec=>get_instance( c_abap_user )->get_db_explanation(
      EXPORTING is_data        = VALUE #( type = zcl_abapgit_persistence_ortec=>c_type_ortec value = c_abap_user )
      CHANGING  cv_descr       = lv_descr
                cs_explanation = ls_explanation ).

    cl_abap_unit_assert=>assert_equals( act = lv_descr exp = 'ORTEC User Settings' ).
    cl_abap_unit_assert=>assert_initial( ls_explanation ).

  ENDMETHOD.

  METHOD setup.
    TRY.
        mv_shared_xml = zcl_abapgit_persistence_db=>get_instance( )->read(
          iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
          iv_value = zcl_abapgit_persistence_ortec=>c_shared_repo_config ).
        mv_shared_existed = abap_true.
      CATCH zcx_abapgit_not_found.
        CLEAR: mv_shared_xml, mv_shared_existed.
    ENDTRY.
  ENDMETHOD.

  METHOD teardown.
    " Restore the shared repository configuration exactly as it was before
    " the test (it holds real, repository-scoped settings), then delete the
    " test users' own records (correct type, unlike the sibling ltcl_user
    " teardown above which deletes the wrong DB type).
    IF mv_shared_existed = abap_true.
      zcl_abapgit_persistence_db=>get_instance( )->modify(
        iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
        iv_value = zcl_abapgit_persistence_ortec=>c_shared_repo_config
        iv_data  = mv_shared_xml ).
    ELSE.
      zcl_abapgit_persistence_db=>get_instance( )->delete(
        iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
        iv_value = zcl_abapgit_persistence_ortec=>c_shared_repo_config ).
    ENDIF.
    zcl_abapgit_persistence_db=>get_instance( )->delete(
      iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
      iv_value = c_abap_user ).
    zcl_abapgit_persistence_db=>get_instance( )->delete(
      iv_type  = zcl_abapgit_persistence_ortec=>c_type_ortec
      iv_value = c_abap_user_b ).
    CALL FUNCTION 'DB_COMMIT'.
  ENDMETHOD.

ENDCLASS.
