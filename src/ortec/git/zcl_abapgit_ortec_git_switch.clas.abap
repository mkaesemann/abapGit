"! <p class="shorttext synchronized">ORTEC Git Extension Feature Toggle</p>
"!
"! Controls ORTEC persistent cache activation and internal-session feature
"! switches. Administrative cache inspection and deletion are owned by
"! ZCL_ABAPGIT_ORTEC_CACHE_ADMIN.
CLASS zcl_abapgit_ortec_git_switch DEFINITION
  PUBLIC FINAL
  CREATE PRIVATE.

  PUBLIC SECTION.
    CONSTANTS:
      BEGIN OF cs_info,
        BEGIN OF settings,
          name  TYPE string VALUE 'use_repo_obj_cache',
          label TYPE string VALUE 'Use Persistent Git Object Cache',
          hint  TYPE string VALUE 'Use ZAOG_* persisted git object cache for this repository (per-repository setting, default off)',
        END OF settings,
        BEGIN OF serial_batch_settings,
          name  TYPE string VALUE 'use_serial_batch',
          label TYPE string VALUE 'Use Adaptive Batch Serialization',
          hint  TYPE string VALUE 'Use the adaptive batch serializer for this repository (per-repository setting, default off)',
        END OF serial_batch_settings,
        BEGIN OF serial_stats_settings,
          name  TYPE string VALUE 'collect_serial_stats',
          label TYPE string VALUE 'Collect Serialization Statistics',
          hint  TYPE string VALUE 'Collect and display ORTEC serialization statistics for this repository (per-repository setting, default off)',
        END OF serial_stats_settings,
      END OF cs_info.

    "! Local-object bulk-exists optimization switches.
    "! TABL, DTEL, CLAS, and INTF are active after audit validation in IT8.
    CONSTANTS:
      BEGIN OF cs_bulk_exists,
        "! Use the TABL bulk handler instead of standard per-object TABL existence checks.
        tabl_active TYPE abap_bool VALUE abap_true,
        "! Use the DTEL bulk handler instead of standard per-object DTEL existence checks.
        dtel_active TYPE abap_bool VALUE abap_true,
        "! Use the CLAS bulk handler instead of standard per-object CLAS existence checks.
        clas_active TYPE abap_bool VALUE abap_true,
        "! Use the INTF bulk handler instead of standard per-object INTF existence checks.
        intf_active TYPE abap_bool VALUE abap_true,
      END OF cs_bulk_exists.

    "! D4 completeness-strictness mode for object/path resolution (see
    "! .memory/logs/target_design.md §2.3). This is a compile-time constant,
    "! not a session-runtime toggle: switching modes is an explicit code
    "! change + redeploy, used to benchmark the two modes side-by-side.
    "! STRICT (default, ships): a per-commit filtered index is only trusted
    "! as complete once its explicit completion marker row is found; an
    "! index left behind by an interrupted/partial rebuild (corrupt tree,
    "! missing object, decode failure) is correctly detected as incomplete
    "! and is rebuilt again from the persistent object store before any
    "! file is resolved from it. RELAXED (benchmark-only, must never ship as
    "! default): trusts the first indexed row found for the commit, which
    "! does not distinguish a fully-built index from one interrupted
    "! mid-rebuild - kept only to measure the cost of the STRICT marker
    "! check on very large repositories. In both modes, an unresolved
    "! object/path state can never be turned into a Deleted/Modified/Added
    "! verdict (see zcl_abapgit_ortec_obj_store=>cs_object_state); RELAXED
    "! only reduces how many positive resolutions are gathered before an
    "! already-unambiguous outcome is trusted.
    CONSTANTS:
      BEGIN OF cs_absent_strictness,
        mode_strict  TYPE string VALUE 'STRICT',
        mode_relaxed TYPE string VALUE 'RELAXED',
        mode         TYPE string VALUE 'STRICT',
      END OF cs_absent_strictness.

    "! Shared trigger-text prefix for the porcelain 'walk' self-heal
    "! contract (Package E design doc §7, OF-2): zcl_abapgit_ortec_porcelain
    "! =>walk raises every "tree/blob not found" exception with a text
    "! starting with this exact prefix, and its OWN pull_by_branch's CS
    "! check (which decides whether to invalidate all history and retry
    "! once) matches against this same constant - both producer and
    "! consumer must always agree on one literal instead of two independent
    "! copies of the string 'Walk,'.
    CONSTANTS c_walk_error_prefix TYPE string VALUE 'Walk,'.

    "! Check if ORTEC fast path is active for repository URL.
    "! @parameter iv_url |
    "! Repository URL
    "! @parameter rv_active |
    "! ABAP_TRUE if active for current user and repository
    CLASS-METHODS is_active_for_repo
      IMPORTING iv_url           TYPE string
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Check if bulk existence checks are enabled in this internal session.
    "! Defaults to ABAP_FALSE so standard abapGit behavior is unchanged.
    "! @parameter rv_active |
    "! ABAP_TRUE if bulk existence checks are enabled.
    CLASS-METHODS is_bulk_exists_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Enable or disable bulk existence checks in this internal session.
    "! @parameter iv_active |
    "! ABAP_TRUE enables the guarded TADIR bulk-exists hook.
    CLASS-METHODS set_bulk_exists_active
      IMPORTING iv_active TYPE abap_bool.

    "! Check if serializer prefetch is enabled in this internal session.
    "! Defaults to ABAP_FALSE so standard abapGit behavior is unchanged.
    "! In normal production execution, only ZCL_ABAPGIT_ORTEC_SER_ORCH=>
    "! SERIALIZE turns this on, for the duration of its own run (mirroring
    "! its existing prepare()/clear() lifecycle) - see SER-SLICE-3 Phase 7.
    "! @parameter rv_active |
    "! ABAP_TRUE if serializer prefetch is enabled.
    CLASS-METHODS is_serial_prefetch_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Delegates to the same flag as IS_SERIAL_PREFETCH_ACTIVE (SER-SLICE-3
    "! Phase 7): WAPA replacement is only active for the duration of an
    "! ORCH batch run, the single source of truth for both gates.
    CLASS-METHODS is_wapa_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Check if the SER-SLICE-2 adaptive batch serialization path is
    "! enabled for a repository. When IV_URL is supplied, this reads the
    "! persisted per-repository "Use ORTEC Adaptive Batch Serialization"
    "! setting (default OFF). Production callers must always pass IV_URL.
    "! The no-URL fallback (returning the legacy MV_SERIAL_BATCH_ACTIVE
    "! CLASS-DATA) exists only as a test seam for the small number of
    "! existing unit tests/callers that construct a controlled state
    "! without a repository URL.
    "! @parameter iv_url |
    "! Repository URL. Optional test-seam-only fallback when omitted.
    "! @parameter rv_active |
    "! ABAP_TRUE if the adaptive batch path is enabled.
    CLASS-METHODS is_serial_batch_active
      IMPORTING iv_url           TYPE string OPTIONAL
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Enable or disable the SER-SLICE-2 adaptive batch serialization path
    "! in this internal session.
    "! @parameter iv_active |
    "! ABAP_TRUE enables ZCL_ABAPGIT_ORTEC_SER_ORCH=>SERIALIZE dispatch.
    CLASS-METHODS set_serial_batch_active
      IMPORTING iv_active TYPE abap_bool.

    "! Check if timeout avoidance via TH_REDISPATCH is enabled in this internal session.
    "! Defaults to ABAP_FALSE in IT8 so SAT traces can run without redispatch interference.
    "! @parameter rv_active |
    "! ABAP_TRUE if timeout avoidance is enabled.
    CLASS-METHODS is_avoid_timeout_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Enable or disable timeout avoidance via TH_REDISPATCH in this internal session.
    "! @parameter iv_active |
    "! ABAP_TRUE enables centralized TH_REDISPATCH calls.
    CLASS-METHODS set_avoid_timeout_active
      IMPORTING iv_active TYPE abap_bool.

    "! Central timeout-avoidance hook. Keep TH_REDISPATCH calls behind this method.
    CLASS-METHODS avoid_timeout.

    "! Enable or disable serializer prefetch in this internal session.
    "! Production caller is exclusively ZCL_ABAPGIT_ORTEC_SER_ORCH=>SERIALIZE,
    "! which sets this TRUE on entry and FALSE again on every exit path.
    "! @parameter iv_active |
    "! ABAP_TRUE enables the guarded serialization prefetch hook.
    CLASS-METHODS set_serial_prefetch_active
      IMPORTING iv_active TYPE abap_bool.

    "! Check if the FDT0 (BRF+) serialization result cache is enabled in
    "! this internal session.
    "! @parameter rv_active |
    "! ABAP_TRUE if the FDT0 cache is enabled.
    CLASS-METHODS is_fdt0_cache_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Enable or disable the FDT0 (BRF+) serialization result cache in
    "! this internal session.
    "! @parameter iv_active |
    "! ABAP_TRUE enables the FDT0 cache hook.
    CLASS-METHODS set_fdt0_cache_active
      IMPORTING iv_active TYPE abap_bool.

    CLASS-METHODS is_ssfo_cache_active
      RETURNING VALUE(rv_active) TYPE abap_bool.

    CLASS-METHODS set_ssfo_cache_active
      IMPORTING iv_active TYPE abap_bool.

    "! Read the persistent cache flag for a repository from ORTEC persistence.
    "! @parameter iv_url |
    "! Repository URL
    "! @parameter rv_enabled |
    "! ABAP_TRUE if cache usage is enabled
    CLASS-METHODS get_use_repo_cache
      IMPORTING iv_url            TYPE string
      RETURNING VALUE(rv_enabled) TYPE abap_bool.

    "! Persist the repository cache flag in ORTEC persistence.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_enabled |
    "! ABAP_TRUE to enable persistent cache.
    CLASS-METHODS set_use_repo_cache
      IMPORTING iv_url     TYPE string
                iv_enabled TYPE abap_bool.

    "! Read persisted ORTEC adaptive batch serialization flag for a repository.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter rv_enabled |
    "! ABAP_TRUE if adaptive batch serialization is enabled for the repository.
    CLASS-METHODS get_repo_use_serial_batch
      IMPORTING iv_url            TYPE string
      RETURNING VALUE(rv_enabled) TYPE abap_bool.

    "! Persist ORTEC adaptive batch serialization flag for a repository.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_enabled |
    "! ABAP_TRUE to enable adaptive batch serialization.
    CLASS-METHODS set_repo_use_serial_batch
      IMPORTING iv_url     TYPE string
                iv_enabled TYPE abap_bool.

    "! Check if serialization statistics are enabled for a repository.
    "! @parameter iv_url |
    "! Repository URL. Optional test-seam-only fallback when omitted.
    "! @parameter rv_active |
    "! ABAP_TRUE if statistics collection and reporting are enabled.
    CLASS-METHODS is_serial_stats_active
      IMPORTING iv_url           TYPE string OPTIONAL
      RETURNING VALUE(rv_active) TYPE abap_bool.

    "! Read the persisted serialization-statistics flag for a repository.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter rv_enabled |
    "! ABAP_TRUE if statistics are enabled for the repository.
    CLASS-METHODS get_repo_use_serial_stats
      IMPORTING iv_url            TYPE string
      RETURNING VALUE(rv_enabled) TYPE abap_bool.

    "! Persist the serialization-statistics flag for a repository.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_enabled |
    "! ABAP_TRUE to enable statistics collection and reporting.
    CLASS-METHODS set_repo_use_serial_stats
      IMPORTING iv_url     TYPE string
                iv_enabled TYPE abap_bool.

  PRIVATE SECTION.
    CLASS-DATA mv_bulk_exists_active TYPE abap_bool VALUE abap_true.
    "! SER-SLICE-3 Phase 7 (Finding F-1 fix): defaults OFF so the classic
    "! per-object path never consults ORTEC caches; only ORCH's own run
    "! window flips this TRUE, via set_serial_prefetch_active.
    CLASS-DATA mv_serial_prefetch_active TYPE abap_bool VALUE abap_false.
    CLASS-DATA mv_avoid_timeout_active TYPE abap_bool VALUE abap_true.
    CLASS-DATA mv_serial_batch_active TYPE abap_bool VALUE abap_false.
    CLASS-DATA mv_fdt0_cache_active TYPE abap_bool VALUE abap_false.
    CLASS-DATA mv_ssfo_cache_active TYPE abap_bool VALUE abap_false.
    " Unit-test fault injection only; never set by production code.
    CLASS-DATA gv_test_fail_persist TYPE abap_bool.

    "! Raises when the unit-test persistence fault is injected
    "! @raising zcx_abapgit_exception | Simulated persistence failure
    CLASS-METHODS raise_if_test_fail_persist
      RAISING zcx_abapgit_exception.

ENDCLASS.


CLASS zcl_abapgit_ortec_git_switch IMPLEMENTATION.
  METHOD avoid_timeout.
    IF is_avoid_timeout_active( ) = abap_false.
      RETURN.
    ENDIF.

*    IF zcl_abapgit_factory=>get_function_module( )->function_exists( 'TH_REDISPATCH' ) = abap_false.
*      RETURN.
*    ENDIF.

    CALL FUNCTION 'TH_REDISPATCH'
      EXCEPTIONS
        OTHERS = 1.
  ENDMETHOD.

    METHOD get_use_repo_cache.
    TRY.
        raise_if_test_fail_persist( ).
        rv_enabled = zcl_abapgit_persistence_ortec=>get_instance( )->get_repo_use_cache( iv_url ).
      CATCH cx_root.
        rv_enabled = abap_false.
    ENDTRY.
  ENDMETHOD.

  METHOD is_avoid_timeout_active.
    rv_active = mv_avoid_timeout_active.
  ENDMETHOD.

  METHOD is_bulk_exists_active.
    rv_active = mv_bulk_exists_active.
  ENDMETHOD.

  METHOD is_serial_prefetch_active.
    rv_active = mv_serial_prefetch_active.
  ENDMETHOD.

  METHOD set_avoid_timeout_active.
    mv_avoid_timeout_active = iv_active.
  ENDMETHOD.

  METHOD set_bulk_exists_active.
    mv_bulk_exists_active = iv_active.
  ENDMETHOD.

  METHOD set_serial_prefetch_active.
    mv_serial_prefetch_active = iv_active.
  ENDMETHOD.

  METHOD is_fdt0_cache_active.
    rv_active = mv_fdt0_cache_active.
  ENDMETHOD.

  METHOD set_fdt0_cache_active.
    mv_fdt0_cache_active = iv_active.
  ENDMETHOD.

  METHOD is_ssfo_cache_active.
    rv_active = mv_ssfo_cache_active.
  ENDMETHOD.

  METHOD set_ssfo_cache_active.
    mv_ssfo_cache_active = iv_active.
  ENDMETHOD.

  METHOD set_use_repo_cache.
    TRY.
        raise_if_test_fail_persist( ).
        zcl_abapgit_persistence_ortec=>get_instance( )->set_repo_use_cache(
            iv_url       = iv_url
            iv_use_cache = iv_enabled ).
      CATCH cx_root.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD get_repo_use_serial_batch.
    TRY.
        raise_if_test_fail_persist( ).
        rv_enabled = zcl_abapgit_persistence_ortec=>get_instance( )->get_repo_use_serial_batch( iv_url ).
      CATCH cx_root.
        rv_enabled = abap_false.
    ENDTRY.
  ENDMETHOD.

  METHOD set_repo_use_serial_batch.
    TRY.
        raise_if_test_fail_persist( ).
        zcl_abapgit_persistence_ortec=>get_instance( )->set_repo_use_serial_batch(
            iv_url              = iv_url
            iv_use_serial_batch = iv_enabled ).
      CATCH cx_root.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD get_repo_use_serial_stats.
    TRY.
        raise_if_test_fail_persist( ).
        rv_enabled = zcl_abapgit_persistence_ortec=>get_instance( )->get_repo_use_serial_stats( iv_url ).
      CATCH cx_root.
        rv_enabled = abap_false.
    ENDTRY.
  ENDMETHOD.

  METHOD set_repo_use_serial_stats.
    TRY.
        raise_if_test_fail_persist( ).
        zcl_abapgit_persistence_ortec=>get_instance( )->set_repo_use_serial_stats(
            iv_url               = iv_url
            iv_use_serial_stats  = iv_enabled ).
      CATCH cx_root.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD is_active_for_repo.
    rv_active = get_use_repo_cache( iv_url ).
  ENDMETHOD.

  METHOD is_wapa_active.
    rv_active = mv_serial_prefetch_active.
  ENDMETHOD.

  METHOD is_serial_batch_active.
    IF iv_url IS NOT INITIAL.
      rv_active = get_repo_use_serial_batch( iv_url ).
    ELSE.
      rv_active = mv_serial_batch_active.
    ENDIF.
  ENDMETHOD.

  METHOD set_serial_batch_active.
    mv_serial_batch_active = iv_active.
  ENDMETHOD.

  METHOD is_serial_stats_active.
    IF iv_url IS INITIAL.
      RETURN.
    ENDIF.
    rv_active = get_repo_use_serial_stats( iv_url ).
  ENDMETHOD.

  METHOD raise_if_test_fail_persist.
    IF gv_test_fail_persist = abap_true.
      zcx_abapgit_exception=>raise( 'Simulated ORTEC persistence failure (unit test)' ).
    ENDIF.
  ENDMETHOD.

ENDCLASS.

