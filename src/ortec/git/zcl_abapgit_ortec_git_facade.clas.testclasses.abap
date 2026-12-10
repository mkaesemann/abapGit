"! Offline repository double: implements only zif_abapgit_repo (not
"! zif_abapgit_repo_online), so the filtered walk takes its non-online
"! short-circuit and asks the repository itself for its remote files.
CLASS ltd_offline_repo DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo PARTIALLY IMPLEMENTED.
    DATA mt_files      TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA mi_obj_filter TYPE REF TO zif_abapgit_object_filter.
    DATA mv_calls      TYPE i.
ENDCLASS.

CLASS ltd_offline_repo IMPLEMENTATION.
  METHOD zif_abapgit_repo~get_files_remote.
    mv_calls = mv_calls + 1.
    mi_obj_filter = ii_obj_filter.
    rt_files = mt_files.
  ENDMETHOD.
ENDCLASS.

CLASS ltd_obj_filter DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_object_filter PARTIALLY IMPLEMENTED.
ENDCLASS.

CLASS ltd_obj_filter IMPLEMENTATION.
ENDCLASS.

CLASS ltcl_git_facade DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    "! A repository that is not an online repository is resolved through
    "! its own get_files_remote, with the caller's object filter forwarded
    "! unchanged and the result returned as-is (no HTTP, no ORTEC state).
    METHODS offline_repo_delegates FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_git_facade IMPLEMENTATION.
  METHOD offline_repo_delegates.
    DATA lo_repo   TYPE REF TO ltd_offline_repo.
    DATA lo_filter TYPE REF TO ltd_obj_filter.
    DATA ls_file   LIKE LINE OF lo_repo->mt_files.
    DATA lt_files  TYPE zif_abapgit_git_definitions=>ty_files_tt.

    CREATE OBJECT lo_repo.
    CREATE OBJECT lo_filter.

    ls_file-path     = '/src/'.
    ls_file-filename = 'zfacade.prog.abap'.
    ls_file-sha1     = 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'.
    APPEND ls_file TO lo_repo->mt_files.

    lt_files = zcl_abapgit_ortec_git_facade=>resolve_filtered_remote(
      ii_repo_online = lo_repo
      ii_obj_filter  = lo_filter ).

    cl_abap_unit_assert=>assert_equals( act = lt_files exp = lo_repo->mt_files ).
    cl_abap_unit_assert=>assert_equals( act = lo_repo->mv_calls exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( lo_repo->mi_obj_filter = lo_filter ) ).
  ENDMETHOD.
ENDCLASS.
