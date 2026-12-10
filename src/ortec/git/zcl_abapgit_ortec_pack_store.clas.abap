"! <p class="shorttext synchronized">ORTEC Git Pack Metadata Store</p>
"! Manages pack metadata in ZAOG_PACK_META and optional raw packfile
"! storage in ZAOG_RAW_PACK for resume support.
CLASS zcl_abapgit_ortec_pack_store DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES ty_repo_key TYPE c LENGTH 12.
    TYPES ty_pack_id  TYPE c LENGTH 32.

    CLASS-METHODS register_pack
      IMPORTING iv_repo_key   TYPE ty_repo_key
                iv_pack_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_obj_count  TYPE i
                iv_total_size TYPE i
      RETURNING VALUE(rv_pack_id) TYPE ty_pack_id
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS update_progress
      IMPORTING iv_repo_key    TYPE ty_repo_key
                iv_pack_id     TYPE ty_pack_id
                iv_obj_decoded TYPE i
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS mark_complete
      IMPORTING iv_repo_key TYPE ty_repo_key
                iv_pack_id  TYPE ty_pack_id
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS store_raw_pack
      IMPORTING iv_repo_key TYPE ty_repo_key
                iv_pack_id  TYPE ty_pack_id
                iv_raw_data TYPE xstring
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS get_raw_pack
      IMPORTING iv_repo_key   TYPE ty_repo_key
                iv_pack_id    TYPE ty_pack_id
      RETURNING VALUE(rv_raw) TYPE xstring
      RAISING   zcx_abapgit_ortec_git.

    CLASS-METHODS cleanup_repo
      IMPORTING iv_repo_key TYPE ty_repo_key.

  PROTECTED SECTION.
  PRIVATE SECTION.
    "! Test seam: simulate a UUID generator failure in register_pack
    CLASS-DATA gv_test_fail_uuid TYPE abap_bool.
    "! Test seam: fixed pack id instead of a fresh UUID (provokes a duplicate key)
    CLASS-DATA gv_test_pack_id TYPE ty_pack_id.
    "! Test seam: simulate a raw pack DB write failure
    CLASS-DATA gv_test_fail_db TYPE abap_bool.

    CLASS-METHODS raise_if_test_fail_uuid
      RAISING cx_uuid_error.
    CLASS-METHODS raise_if_test_fail_db
      RAISING zcx_abapgit_exception.
ENDCLASS.


CLASS zcl_abapgit_ortec_pack_store IMPLEMENTATION.

  METHOD register_pack.
    DATA ls_meta TYPE zaog_pack_meta.
    DATA lv_ts   TYPE timestampl.
    GET TIME STAMP FIELD lv_ts.

    TRY.
        raise_if_test_fail_uuid( ).
        rv_pack_id = cl_system_uuid=>create_uuid_c32_static( ).
      CATCH cx_uuid_error.
        zcx_abapgit_ortec_git=>raise( |UUID generation failed| ).
    ENDTRY.
    IF gv_test_pack_id IS NOT INITIAL.
      rv_pack_id = gv_test_pack_id.
    ENDIF.

    ls_meta-repo_key    = iv_repo_key.
    ls_meta-pack_id     = rv_pack_id.
    ls_meta-pack_sha1   = iv_pack_sha1.
    ls_meta-obj_count   = iv_obj_count.
    ls_meta-obj_decoded = 0.
    ls_meta-total_size  = iv_total_size.
    ls_meta-status      = 'P'. " partial
    ls_meta-received_at = lv_ts.

    INSERT zaog_pack_meta FROM ls_meta.
    IF sy-subrc <> 0.
      zcx_abapgit_ortec_git=>raise( |Failed to register pack| ).
    ENDIF.
  ENDMETHOD.

  METHOD update_progress.
    UPDATE zaog_pack_meta
      SET obj_decoded = iv_obj_decoded
      WHERE repo_key = iv_repo_key
        AND pack_id  = iv_pack_id.
  ENDMETHOD.

  METHOD mark_complete.
    UPDATE zaog_pack_meta
      SET status = 'C'
      WHERE repo_key = iv_repo_key
        AND pack_id  = iv_pack_id.
  ENDMETHOD.

  METHOD store_raw_pack.
    TRY.
        raise_if_test_fail_db( ).
        zcl_abapgit_ortec_pack_raw=>store(
          iv_repo_key = iv_repo_key
          iv_pack_id  = iv_pack_id
          iv_raw_data = iv_raw_data ).
      CATCH zcx_abapgit_exception.
        zcx_abapgit_ortec_git=>raise( |Failed to store raw pack| ).
    ENDTRY.
  ENDMETHOD.

  METHOD get_raw_pack.
    TRY.
        rv_raw = zcl_abapgit_ortec_pack_raw=>load(
          iv_repo_key = iv_repo_key
          iv_pack_id  = iv_pack_id ).
      CATCH zcx_abapgit_exception.
        zcx_abapgit_ortec_git=>raise( |Raw pack not found| ).
    ENDTRY.
  ENDMETHOD.

  METHOD cleanup_repo.
    DELETE FROM zaog_pack_meta WHERE repo_key = iv_repo_key.
    zcl_abapgit_ortec_pack_raw=>delete_repo( iv_repo_key ).
  ENDMETHOD.

  METHOD raise_if_test_fail_uuid.
    IF gv_test_fail_uuid = abap_true.
      RAISE EXCEPTION TYPE cx_uuid_error.
    ENDIF.
  ENDMETHOD.

  METHOD raise_if_test_fail_db.
    IF gv_test_fail_db = abap_true.
      zcx_abapgit_exception=>raise( |Simulated DB error| ).
    ENDIF.
  ENDMETHOD.

ENDCLASS.
