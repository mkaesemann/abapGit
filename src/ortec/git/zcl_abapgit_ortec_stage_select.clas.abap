CLASS zcl_abapgit_ortec_stage_select DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC .

  PUBLIC SECTION.

    "! Builds the stage from the files selected on the stage page.
    "! Same result and messages as LCL_SELECTED of ZCL_ABAPGIT_GUI_PAGE_STAGE, but the status, local file and
    "! file name lookups use hashed indexes that are built once per call. The standard code scans the
    "! complete status for every selected file (quadratic): with 13,951 selected files and 44,991 status
    "! rows of the OS4 repository it ran into TIME_OUT.
    "! @parameter io_files | Selected files of the stage page (key = full path, value = stage method)
    "! @parameter it_status | Repository status
    "! @parameter it_local | Local files
    "! @parameter ro_stage | Stage with the selected files
    "! @raising zcx_abapgit_exception | Empty selection, name conflict, unknown file or unknown method
    CLASS-METHODS stage_selected
      IMPORTING
        !io_files       TYPE REF TO zcl_abapgit_string_map
        !it_status      TYPE zif_abapgit_definitions=>ty_results_ts_path
        !it_local       TYPE zif_abapgit_definitions=>ty_files_item_tt
      RETURNING
        VALUE(ro_stage) TYPE REF TO zcl_abapgit_stage
      RAISING
        zcx_abapgit_exception .
  PROTECTED SECTION.
  PRIVATE SECTION.

    TYPES:
      BEGIN OF ty_status_index,
        path     TYPE string,
        filename TYPE string,
        status   TYPE REF TO zif_abapgit_definitions=>ty_result,
      END OF ty_status_index .
    TYPES:
      ty_status_index_tt TYPE HASHED TABLE OF ty_status_index WITH UNIQUE KEY path filename .
    TYPES:
      BEGIN OF ty_local_index,
        path     TYPE string,
        filename TYPE string,
        local    TYPE REF TO zif_abapgit_definitions=>ty_file_item,
      END OF ty_local_index .
    TYPES:
      ty_local_index_tt TYPE HASHED TABLE OF ty_local_index WITH UNIQUE KEY path filename .
    TYPES:
      BEGIN OF ty_name_index,
        name TYPE string,
        keys TYPE string_table,
      END OF ty_name_index .
    TYPES:
      ty_name_index_tt TYPE HASHED TABLE OF ty_name_index WITH UNIQUE KEY name .

    "! Raises an error if an added file exists in another path (package) that is not removed
    CLASS-METHODS check_selected
      IMPORTING
        !io_files TYPE REF TO zcl_abapgit_string_map
      RAISING
        zcx_abapgit_exception .
    "! Selected files that are not removed, grouped by the upper case file name (last path segment)
    CLASS-METHODS build_name_index
      IMPORTING
        !io_files       TYPE REF TO zcl_abapgit_string_map
      RETURNING
        VALUE(rt_index) TYPE ty_name_index_tt .
    "! Standard pattern check, used for file names with CP wildcards (* +) or a slash
    CLASS-METHODS find_conflict_by_pattern
      IMPORTING
        !io_files     TYPE REF TO zcl_abapgit_string_map
        !iv_key       TYPE string
        !iv_name      TYPE string
      RETURNING
        VALUE(rv_key) TYPE string .
    "! Status rows by upper case path and file name; the first row wins like in the standard scan
    CLASS-METHODS build_status_index
      IMPORTING
        !it_status      TYPE zif_abapgit_definitions=>ty_results_ts_path
      RETURNING
        VALUE(rt_index) TYPE ty_status_index_tt .
    "! Local files by exact path and file name; the first file wins like in the standard READ TABLE
    CLASS-METHODS build_local_index
      IMPORTING
        !it_local       TYPE zif_abapgit_definitions=>ty_files_item_tt
      RETURNING
        VALUE(rt_index) TYPE ty_local_index_tt .
    CLASS-METHODS read_status
      IMPORTING
        !is_file         TYPE zif_abapgit_git_definitions=>ty_file
        !it_index        TYPE ty_status_index_tt
      RETURNING
        VALUE(rs_status) TYPE zif_abapgit_definitions=>ty_result
      RAISING
        zcx_abapgit_exception .
ENDCLASS.



CLASS zcl_abapgit_ortec_stage_select IMPLEMENTATION.


  METHOD build_local_index.

    DATA ls_index TYPE ty_local_index.
    DATA lr_local TYPE REF TO zif_abapgit_definitions=>ty_file_item.

    LOOP AT it_local REFERENCE INTO lr_local.
      ls_index-path     = lr_local->file-path.
      ls_index-filename = lr_local->file-filename.
      ls_index-local    = lr_local.
      " A duplicate key is not inserted, so the first file wins
      INSERT ls_index INTO TABLE rt_index.
    ENDLOOP.

  ENDMETHOD.


  METHOD build_name_index.

    DATA lv_offset TYPE i.
    DATA lv_name   TYPE string.
    DATA ls_index  TYPE ty_name_index.

    FIELD-SYMBOLS <ls_item>  LIKE LINE OF io_files->mt_entries.
    FIELD-SYMBOLS <ls_index> LIKE LINE OF rt_index.

    LOOP AT io_files->mt_entries ASSIGNING <ls_item> WHERE v <> zif_abapgit_definitions=>c_method-rm.

      " The standard pattern '*/<NAME>' only matches keys with a slash
      lv_offset = find( val = <ls_item>-k
                        sub = '/'
                        occ = -1 ).
      IF lv_offset < 0.
        CONTINUE.
      ENDIF.

      lv_name = to_upper( substring( val = <ls_item>-k
                                     off = lv_offset + 1 ) ).

      READ TABLE rt_index ASSIGNING <ls_index> WITH TABLE KEY name = lv_name.
      IF sy-subrc <> 0.
        ls_index-name = lv_name.
        INSERT ls_index INTO TABLE rt_index ASSIGNING <ls_index>.
      ENDIF.
      APPEND <ls_item>-k TO <ls_index>-keys.

    ENDLOOP.

  ENDMETHOD.


  METHOD build_status_index.

    DATA ls_index  TYPE ty_status_index.
    DATA lr_status TYPE REF TO zif_abapgit_definitions=>ty_result.

    LOOP AT it_status REFERENCE INTO lr_status.
      ls_index-path     = to_upper( lr_status->path ).
      ls_index-filename = to_upper( lr_status->filename ).
      ls_index-status   = lr_status.
      " A duplicate key is not inserted, so the first row wins
      INSERT ls_index INTO TABLE rt_index.
    ENDLOOP.

  ENDMETHOD.


  METHOD check_selected.

    DATA ls_file        TYPE zif_abapgit_git_definitions=>ty_file.
    DATA lv_name        TYPE string.
    DATA lv_conflict    TYPE string.
    DATA lt_names       TYPE ty_name_index_tt.
    DATA lv_names_built TYPE abap_bool.

    FIELD-SYMBOLS <ls_item> LIKE LINE OF io_files->mt_entries.
    FIELD-SYMBOLS <ls_name> LIKE LINE OF lt_names.
    FIELD-SYMBOLS <lv_key>  TYPE string.

    " Check all added files if they exist in different paths (packages) without being removed
    LOOP AT io_files->mt_entries ASSIGNING <ls_item> WHERE v = zif_abapgit_definitions=>c_method-add.

      zcl_abapgit_path=>split_file_location(
        EXPORTING
          iv_fullpath = <ls_item>-k
        IMPORTING
          ev_path     = ls_file-path
          ev_filename = ls_file-filename ).

      " Skip packages since they all have identical filenames
      IF to_lower( ls_file-filename ) CP 'package.devc.*'.
        CONTINUE.
      ENDIF.

      CLEAR lv_conflict.
      lv_name = to_upper( ls_file-filename ).

      IF lv_name CA '*+/'.
        lv_conflict = find_conflict_by_pattern(
          io_files = io_files
          iv_key   = <ls_item>-k
          iv_name  = lv_name ).
      ELSE.
        IF lv_names_built = abap_false.
          lt_names = build_name_index( io_files ).
          lv_names_built = abap_true.
        ENDIF.

        READ TABLE lt_names ASSIGNING <ls_name> WITH TABLE KEY name = lv_name.
        IF sy-subrc = 0.
          LOOP AT <ls_name>-keys ASSIGNING <lv_key> WHERE table_line <> <ls_item>-k.
            lv_conflict = <lv_key>.
            EXIT.
          ENDLOOP.
        ENDIF.
      ENDIF.

      IF lv_conflict IS NOT INITIAL.
        zcx_abapgit_exception=>raise( |In order to add { to_lower( <ls_item>-k ) }, | &&
                                      |you have to remove { to_lower( lv_conflict ) }| ).
      ENDIF.

    ENDLOOP.

  ENDMETHOD.


  METHOD find_conflict_by_pattern.

    DATA lv_pattern TYPE string.

    FIELD-SYMBOLS <ls_item> LIKE LINE OF io_files->mt_entries.

    lv_pattern = '*/' && iv_name.
    REPLACE ALL OCCURRENCES OF '#' IN lv_pattern WITH '##'. " for CP

    LOOP AT io_files->mt_entries ASSIGNING <ls_item>
      WHERE k CP lv_pattern AND k <> iv_key AND v <> zif_abapgit_definitions=>c_method-rm.
      rv_key = <ls_item>-k.
      RETURN.
    ENDLOOP.

  ENDMETHOD.


  METHOD read_status.

    DATA lv_path     TYPE string.
    DATA lv_filename TYPE string.

    FIELD-SYMBOLS <ls_index> LIKE LINE OF it_index.

    lv_path     = to_upper( is_file-path ).
    lv_filename = to_upper( is_file-filename ).

    READ TABLE it_index ASSIGNING <ls_index>
      WITH TABLE KEY path     = lv_path
                     filename = lv_filename.
    IF sy-subrc = 0.
      rs_status = <ls_index>-status->*.
      RETURN.
    ENDIF.

    " see https://github.com/abapGit/abapGit/issues/3073
    zcx_abapgit_exception=>raise(
      |Unable to stage { is_file-filename }. If the filename contains spaces, this is a known issue.| &&
      | Consider ignoring or staging the file at a later time.| ).

  ENDMETHOD.


  METHOD stage_selected.

    DATA ls_file         TYPE zif_abapgit_git_definitions=>ty_file.
    DATA ls_status       TYPE zif_abapgit_definitions=>ty_result.
    DATA lt_status_index TYPE ty_status_index_tt.
    DATA lt_local_index  TYPE ty_local_index_tt.

    FIELD-SYMBOLS <ls_item>  LIKE LINE OF io_files->mt_entries.
    FIELD-SYMBOLS <ls_local> LIKE LINE OF lt_local_index.

    IF io_files->size( ) = 0.
      zcx_abapgit_exception=>raise( 'process_stage_list: empty list' ).
    ENDIF.

    check_selected( io_files ).

    lt_status_index = build_status_index( it_status ).
    lt_local_index  = build_local_index( it_local ).

    CREATE OBJECT ro_stage.

    LOOP AT io_files->mt_entries ASSIGNING <ls_item>
      "Ignore Files that we don't want to stage, so any errors don't stop the staging process
      WHERE v <> zif_abapgit_definitions=>c_method-skip.

      zcl_abapgit_path=>split_file_location(
        EXPORTING
          iv_fullpath = <ls_item>-k
        IMPORTING
          ev_path     = ls_file-path
          ev_filename = ls_file-filename ).

      " The client sends the key in upper case, status and local files can be lower, upper or mixed case
      ls_status = read_status( is_file  = ls_file
                               it_index = lt_status_index ).

      " ls_status has the right case, therefore use it also for ls_file
      ls_file-path     = ls_status-path.
      ls_file-filename = ls_status-filename.

      CASE <ls_item>-v.
        WHEN zif_abapgit_definitions=>c_method-add.
          READ TABLE lt_local_index ASSIGNING <ls_local>
            WITH TABLE KEY path     = ls_file-path
                           filename = ls_file-filename.
          IF sy-subrc <> 0.
            zcx_abapgit_exception=>raise( |process_stage_list: unknown file { ls_file-path }{ ls_file-filename }| ).
          ENDIF.

          ro_stage->add( iv_path     = <ls_local>-local->file-path
                         iv_filename = <ls_local>-local->file-filename
                         is_status   = ls_status
                         iv_data     = <ls_local>-local->file-data ).
        WHEN zif_abapgit_definitions=>c_method-ignore.
          ro_stage->ignore( iv_path     = ls_file-path
                            iv_filename = ls_file-filename ).
        WHEN zif_abapgit_definitions=>c_method-rm.
          ro_stage->rm( iv_path     = ls_file-path
                        is_status   = ls_status
                        iv_filename = ls_file-filename ).
        WHEN zif_abapgit_definitions=>c_method-skip.
          " Do nothing. Never happens as it is filtered out before. Just for completeness.
        WHEN OTHERS.
          zcx_abapgit_exception=>raise( |process_stage_list: unknown method { <ls_item>-v }| ).
      ENDCASE.

    ENDLOOP.

  ENDMETHOD.
ENDCLASS.
