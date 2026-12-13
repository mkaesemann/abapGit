CLASS zcl_abapgit_gui_page_stage DEFINITION
  PUBLIC
  INHERITING FROM zcl_abapgit_gui_component
  FINAL
  CREATE PRIVATE.

  PUBLIC SECTION.

    INTERFACES:
      zif_abapgit_gui_event_handler,
      zif_abapgit_gui_hotkeys,
      zif_abapgit_gui_menu_provider,
      zif_abapgit_gui_renderable.

    CONSTANTS: BEGIN OF c_action,
                 stage_refresh TYPE string VALUE 'stage_refresh',
                 stage_all     TYPE string VALUE 'stage_all',
                 stage_commit  TYPE string VALUE 'stage_commit',
                 stage_filter  TYPE string VALUE 'stage_filter',
                 stage_load_all TYPE string VALUE 'stage_load_all',
                 stage_page_first TYPE string VALUE 'stage_page_first',
                 stage_page_prev TYPE string VALUE 'stage_page_prev',
                 stage_page_next TYPE string VALUE 'stage_page_next',
                 stage_page_last TYPE string VALUE 'stage_page_last',
                 stage_page_jump TYPE string VALUE 'stage_page_jump',
                 stage_virtual_filter TYPE string VALUE 'stage_virtual_filter',
                 stage_page_size TYPE string VALUE 'stage_page_size',
                 stage_transport_filter TYPE string VALUE 'stage_transport_filter',
               END OF c_action.
    CONSTANTS c_large_repo_threshold TYPE i VALUE 3000.
    " Default: use ORTEC stage renderer for all stage operations.
    " Set to abap_true to restore the standard abapGit stage page.
    CONSTANTS c_use_standard_stage TYPE abap_bool VALUE abap_false.

    CLASS-METHODS create
      IMPORTING
        ii_repo_online   TYPE REF TO zif_abapgit_repo_online
        iv_seed          TYPE string OPTIONAL
        iv_sci_result    TYPE zif_abapgit_definitions=>ty_sci_result DEFAULT zif_abapgit_definitions=>c_sci_result-no_run
        ii_obj_filter    TYPE REF TO zif_abapgit_object_filter OPTIONAL
        iv_changed_by    TYPE syuname OPTIONAL
        ii_force_refresh TYPE abap_bool
      RETURNING
        VALUE(ri_page)   TYPE REF TO zif_abapgit_gui_renderable
      RAISING
        zcx_abapgit_exception.

    METHODS constructor
      IMPORTING
        ii_repo_online   TYPE REF TO zif_abapgit_repo_online
        iv_seed          TYPE string OPTIONAL
        iv_sci_result    TYPE zif_abapgit_definitions=>ty_sci_result DEFAULT zif_abapgit_definitions=>c_sci_result-no_run
        ii_obj_filter    TYPE REF TO zif_abapgit_object_filter OPTIONAL
        iv_changed_by    TYPE syuname OPTIONAL
        ii_force_refresh TYPE abap_bool
      RAISING
        zcx_abapgit_exception.

  PROTECTED SECTION.

  PRIVATE SECTION.

    DATA mi_repo TYPE REF TO zif_abapgit_repo.
    DATA mi_repo_online TYPE REF TO zif_abapgit_repo_online.
    DATA ms_files TYPE zif_abapgit_definitions=>ty_stage_files .
    DATA mv_seed TYPE string .               " Unique page id to bind JS sessionStorage
    DATA mv_filter_value TYPE string .
    DATA mv_sci_result TYPE zif_abapgit_definitions=>ty_sci_result.
    DATA mi_obj_filter TYPE REF TO zif_abapgit_object_filter.
    DATA mo_popup_picklist TYPE REF TO zcl_abapgit_gui_picklist.
    DATA mv_load_all TYPE abap_bool.
    DATA mv_virtual_offset TYPE i.
    " ORTEC: ms_files holds every changed file (no object name pre-filter applied)
    DATA mv_files_complete TYPE abap_bool.
    DATA mv_transport_filter TYPE string.

    METHODS render_list
      RETURNING
        VALUE(ri_html) TYPE REF TO zif_abapgit_html
      RAISING
        zcx_abapgit_exception .
    METHODS render_file
      IMPORTING
        !iv_context    TYPE string
        !is_file       TYPE zif_abapgit_git_definitions=>ty_file
        !is_item       TYPE zif_abapgit_definitions=>ty_item OPTIONAL
        !is_status     TYPE zif_abapgit_definitions=>ty_result
        !iv_changed_by TYPE syuname OPTIONAL
        !iv_transport  TYPE trkorr OPTIONAL
      RETURNING
        VALUE(ri_html) TYPE REF TO zif_abapgit_html
      RAISING
        zcx_abapgit_exception .
    METHODS render_actions
      RETURNING
        VALUE(ri_html) TYPE REF TO zif_abapgit_html .
    METHODS stage_selected
      IMPORTING
        !ii_event       TYPE REF TO zif_abapgit_gui_event
      RETURNING
        VALUE(ro_stage) TYPE REF TO zcl_abapgit_stage
      RAISING
        zcx_abapgit_exception .
    METHODS stage_all
      RETURNING
        VALUE(ro_stage) TYPE REF TO zcl_abapgit_stage
      RAISING
        zcx_abapgit_exception .
    METHODS get_page_patch
      IMPORTING
        !io_stage      TYPE REF TO zcl_abapgit_stage
      RETURNING
        VALUE(ri_page) TYPE REF TO zif_abapgit_gui_renderable
      RAISING
        zcx_abapgit_exception .
    METHODS count_default_files_to_commit
      RETURNING
        VALUE(rv_count) TYPE i .
    METHODS render_large_repo_warning
      RETURNING
        VALUE(ri_html) TYPE REF TO zif_abapgit_html .
    METHODS count_changed_files
      RETURNING
        VALUE(rv_count) TYPE i .
    METHODS is_large_repo_gate_active
      RETURNING
        VALUE(rv_active) TYPE abap_bool .
    METHODS is_virtual_stage_candidate
      RETURNING
        VALUE(rv_candidate) TYPE abap_bool .
    METHODS is_virtual_stage_active
      RETURNING
        VALUE(rv_active) TYPE abap_bool .
    METHODS get_virtual_window_size
      RETURNING
        VALUE(rv_size) TYPE i .
    METHODS get_list_size
      RETURNING
        VALUE(rv_size) TYPE i .
    METHODS get_virtual_total
      RETURNING
        VALUE(rv_count) TYPE i .
    METHODS render_scripts
      RETURNING
        VALUE(ri_html) TYPE REF TO zif_abapgit_html
      RAISING
        zcx_abapgit_exception .
    METHODS init_files
      RAISING
        zcx_abapgit_exception .
    METHODS switch_branch
      IMPORTING
        !io_picklist TYPE REF TO zcl_abapgit_gui_picklist OPTIONAL
      RAISING
        zcx_abapgit_exception .
    METHODS handle_picklist_state
      RAISING
        zcx_abapgit_exception .
ENDCLASS.



CLASS zcl_abapgit_gui_page_stage IMPLEMENTATION.


  METHOD constructor.

    DATA lv_ts TYPE timestamp.

    super->constructor( ).

    mi_repo        = ii_repo_online.
    mi_repo_online = ii_repo_online.
    mv_seed        = iv_seed.
    mv_sci_result  = iv_sci_result.
    mi_obj_filter  = ii_obj_filter.
    " Same as the "me" link in the "Changed by" column: a filter the user can clear
    mv_filter_value = to_lower( iv_changed_by ).
    IF iv_changed_by IS NOT INITIAL.
      " ORTEC: the user name is no object name pattern, so skip the object pre-filter
      " in init_files; the virtual list filters by "changed by" itself
      mv_load_all = abap_true.
    ENDIF.

    " force refresh on stage, to make sure the latest local and remote files are used
    IF ii_force_refresh = abap_true.
      ii_repo_online->zif_abapgit_repo~refresh( ).
    ENDIF.

    IF mv_seed IS INITIAL. " Generate based on time unless obtained from diff page
      GET TIME STAMP FIELD lv_ts.
      mv_seed = |stage{ lv_ts }|.
    ENDIF.

    init_files( ).

  ENDMETHOD.


  METHOD count_default_files_to_commit.

    FIELD-SYMBOLS <ls_status> LIKE LINE OF ms_files-status.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF ms_files-remote.

    rv_count = lines( ms_files-local ).

    LOOP AT ms_files-remote ASSIGNING <ls_remote>.
      READ TABLE ms_files-status ASSIGNING <ls_status>
        WITH TABLE KEY
          path     = <ls_remote>-path
          filename = <ls_remote>-filename.
      ASSERT sy-subrc = 0.

      IF <ls_status>-lstate = zif_abapgit_definitions=>c_state-deleted
        AND <ls_status>-rstate = zif_abapgit_definitions=>c_state-unchanged.
        rv_count = rv_count + 1.
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD create.

    DATA lo_component TYPE REF TO zcl_abapgit_gui_page_stage.

    CREATE OBJECT lo_component
      EXPORTING
        ii_repo_online   = ii_repo_online
        iv_seed          = iv_seed
        iv_sci_result    = iv_sci_result
        ii_force_refresh = ii_force_refresh
        ii_obj_filter    = ii_obj_filter
        iv_changed_by    = iv_changed_by.

    ri_page = zcl_abapgit_gui_page_hoc=>create(
      iv_page_title         = 'Stage'
      ii_page_menu_provider = lo_component
      ii_child_component    = lo_component ).

  ENDMETHOD.


  METHOD get_page_patch.

    DATA: lv_key   TYPE zif_abapgit_persistence=>ty_repo-key,
          lt_files TYPE zif_abapgit_definitions=>ty_stage_tt.

    lv_key = mi_repo->get_key( ).
    lt_files = io_stage->get_all( ).

    DELETE lt_files WHERE method <> zif_abapgit_definitions=>c_method-add
                      AND method <> zif_abapgit_definitions=>c_method-rm.

    IF lt_files IS INITIAL.
      " No selection: patch the same file set as the default commit (stage_all)
      lt_files = stage_all( )->get_all( ).
      DELETE lt_files WHERE method <> zif_abapgit_definitions=>c_method-add
                        AND method <> zif_abapgit_definitions=>c_method-rm.
    ENDIF.

    ri_page  = zcl_abapgit_gui_page_patch=>create(
      iv_key        = lv_key
      it_files      = lt_files
      iv_sci_result = mv_sci_result ).

  ENDMETHOD.


  METHOD handle_picklist_state.

    DATA lo_picklist TYPE REF TO zcl_abapgit_gui_picklist.

    IF mo_popup_picklist IS BOUND AND
      ( mo_popup_picklist->is_fulfilled( ) = abap_true OR mo_popup_picklist->is_in_page( ) = abap_false ).
      " Picklist is either fulfilled OR
      " it was on its own page and user went back from it via F3/ESC and the picklist had no "graceful back" handler
      " Consume the picklist before dispatching. The handlers below run during
      " rendering and may fail or be cancelled, and the GUI re-renders the page
      " to display the error - the action must not be replayed then
      lo_picklist = mo_popup_picklist.
      CLEAR mo_popup_picklist.

      CASE lo_picklist->id( ).
        WHEN zif_abapgit_definitions=>c_action-git_branch_switch.
          switch_branch( lo_picklist ).
        WHEN OTHERS.
          zcx_abapgit_exception=>raise( |Unexpected picklist id { lo_picklist->id( ) }| ).
      ENDCASE.
    ENDIF.

  ENDMETHOD.


  METHOD init_files.
    DATA li_obj_filter TYPE REF TO zif_abapgit_object_filter.
    DATA lt_local LIKE ms_files-local.
    DATA lt_remote LIKE ms_files-remote.
    DATA lv_pattern TYPE string.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF ms_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF ms_files-remote.

    " ORTEC: cached file set and changed-by/transport map belong to the previous load
    zcl_abapgit_ortec_git_stage=>reset_caches( ).

    li_obj_filter = mi_obj_filter.
    IF mv_filter_value IS NOT INITIAL AND mv_load_all = abap_false.
      CREATE OBJECT li_obj_filter TYPE lcl_stage_object_filter
        EXPORTING
          ii_repo         = mi_repo
          iv_filter_value = mv_filter_value
          ii_obj_filter   = mi_obj_filter.
    ENDIF.

    ms_files = zcl_abapgit_stage_logic=>get_stage_logic( )->get( ii_repo_online = mi_repo_online
                                                                 ii_obj_filter  = li_obj_filter ).
    mv_files_complete = boolc( mv_filter_value IS INITIAL OR mv_load_all = abap_true ).

    IF mv_filter_value IS NOT INITIAL AND mv_load_all = abap_false.
      lv_pattern = '*' && to_upper( mv_filter_value ) && '*'.

      LOOP AT ms_files-local ASSIGNING <ls_local>.
        IF to_upper( <ls_local>-item-obj_type ) CP lv_pattern
            OR to_upper( <ls_local>-item-obj_name ) CP lv_pattern
            OR to_upper( <ls_local>-item-devclass ) CP lv_pattern
            OR to_upper( <ls_local>-file-path ) CP lv_pattern
            OR to_upper( <ls_local>-file-filename ) CP lv_pattern.
          APPEND <ls_local> TO lt_local.
        ENDIF.
      ENDLOOP.
      ms_files-local = lt_local.

      LOOP AT ms_files-remote ASSIGNING <ls_remote>.
        IF to_upper( <ls_remote>-path ) CP lv_pattern
            OR to_upper( <ls_remote>-filename ) CP lv_pattern.
          APPEND <ls_remote> TO lt_remote.
        ENDIF.
      ENDLOOP.
      ms_files-remote = lt_remote.
    ENDIF.

    IF lines( ms_files-local ) = 0 AND lines( ms_files-remote ) = 0.
      mi_repo->refresh( ).
      zcx_abapgit_exception=>raise( 'There are no changes that could be staged' ).
    ENDIF.
  ENDMETHOD.


  METHOD count_changed_files.

    rv_count = lines( ms_files-local ) + lines( ms_files-remote ).

  ENDMETHOD.


  METHOD is_large_repo_gate_active.

    rv_active = abap_false.

  ENDMETHOD.


  METHOD is_virtual_stage_candidate.

    IF c_use_standard_stage = abap_false.
      rv_candidate = abap_true.
      RETURN.
    ENDIF.

    rv_candidate = boolc(
      zcl_abapgit_ortec_git_stage=>is_virtual_active(
        iv_changed_file_count = count_changed_files( )
        iv_load_all           = abap_true
        iv_threshold          = c_large_repo_threshold ) = abap_true ).

  ENDMETHOD.


  METHOD is_virtual_stage_active.

    IF c_use_standard_stage = abap_false.
      rv_active = abap_true.
      RETURN.
    ENDIF.

    rv_active = zcl_abapgit_ortec_git_stage=>is_virtual_active(
      iv_changed_file_count = count_changed_files( )
      iv_load_all           = mv_load_all
      iv_threshold          = c_large_repo_threshold ).

  ENDMETHOD.


  METHOD get_virtual_window_size.

    " ORTEC: the stage list has its own page size (default 200); "List Size" is one choice
    rv_size = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>get_page_size( )
      iv_list_size = get_list_size( )
      iv_total     = count_changed_files( ) ).

  ENDMETHOD.


  METHOD get_list_size.

    TRY.
        rv_size = zcl_abapgit_persist_factory=>get_settings( )->read( )->get_max_lines( ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

  ENDMETHOD.


  METHOD get_virtual_total.

    " ORTEC: number of files over all pages after the filters of the last render
    rv_count = zcl_abapgit_ortec_git_stage=>get_filtered_total( ).
    IF rv_count <= 0.
      rv_count = count_changed_files( ).
    ENDIF.

  ENDMETHOD.


  METHOD render_actions.

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.

    " Commit and Patch actions live in the page toolbar (commitBtn / patchBtn,
    " labels managed by StageHelper.updateMenu)

    ri_html->add( '<table class="w100 margin-v5"><tr>' ).

    IF is_virtual_stage_active( ) = abap_true.
      " ORTEC virtual stage: commit actions, driven by the virtual adapter script
      ri_html->add( '<td class="indent5em">' ).
      ri_html->add_a( iv_act   = 'errorStub(event)' " Will be reinit by JS
                      iv_typ   = zif_abapgit_html=>c_action_type-onclick
                      iv_id    = 'commitSelectedButton'
                      iv_style = 'display: none'
                      iv_txt   = 'Commit Selected (<span class="counter"></span>)'
                      iv_opt   = zif_abapgit_html=>c_html_opt-strong ).
      ri_html->add( '&nbsp;&nbsp;' ).
      ri_html->add_a( iv_act   = 'errorStub(event)' " Will be reinit by JS
                      iv_typ   = zif_abapgit_html=>c_action_type-onclick
                      iv_id    = 'commitFilteredButton'
                      iv_style = 'display: none'
                      iv_txt   = 'Add <b>Filtered</b> and Commit (<span class="counter"></span>)' ).
      ri_html->add( '&nbsp;&nbsp;' ).
      ri_html->add_a( iv_act = |{ c_action-stage_all }|
                      iv_id  = 'commitAllButton'
                      iv_txt = |Add All and Commit ({ count_changed_files( ) })| ).
      ri_html->add( '</td>' ).
    ENDIF.

    " Filter bar
    ri_html->add( '<td class="right">' ).
    ri_html->add( '<input class="stage-filter" id="objectSearch"' &&
                  ' type="search" placeholder="Filter Objects"' &&
                  | value="{ mv_filter_value }">| ).
    ri_html->add( '</td>' ).

    ri_html->add( '</tr>' ).
    ri_html->add( '</table>' ).

  ENDMETHOD.


  METHOD render_file.

    DATA: lv_param    TYPE string,
          lv_filename TYPE string.

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.

    lv_filename = is_file-path && is_file-filename.
    " make sure whitespace is preserved in the DOM
    REPLACE ALL OCCURRENCES OF ` ` IN lv_filename WITH '&nbsp;'.

    ri_html->add( |<tr class="{ iv_context }">| ).
    ri_html->add( '<td>' ).
    ri_html->add( zcl_abapgit_gui_chunk_lib=>render_item_state(
      iv_lstate = is_status-lstate
      iv_rstate = is_status-rstate ) ).
    ri_html->add( '</td>' ).

    CASE iv_context.
      WHEN 'local'.
        lv_param = zcl_abapgit_html_action_utils=>file_encode(
          iv_key  = mi_repo->get_key( )
          ig_file = is_file ).

        lv_filename = ri_html->a(
          iv_txt = lv_filename
          iv_act = |{ zif_abapgit_definitions=>c_action-go_file_diff }?{ lv_param }| ).

        ri_html->add( |<td class="type">{ is_item-obj_type }</td>| ).
        ri_html->add( |<td class="name">{ lv_filename }</td>| ).
      WHEN 'remote'.
        ri_html->add( |<td class="type">{ is_item-obj_type }</td>| ).
        ri_html->add( |<td class="name">{ lv_filename }</td>| ).
    ENDCASE.

    ri_html->add( '<td class="user">' ).
    ri_html->add( zcl_abapgit_gui_chunk_lib=>render_user_name( iv_changed_by ) ).
    ri_html->add( '</td>' ).

    ri_html->add( '<td class="transport">' ).
    ri_html->add( zcl_abapgit_gui_chunk_lib=>render_transport(
      iv_transport = iv_transport
      iv_obj_type  = is_item-obj_type
      iv_obj_name  = is_item-obj_name ) ).
    ri_html->add( '</td>' ).

    ri_html->add( '<td class="status">?</td>' ).
    ri_html->add( '<td class="cmd"></td>' ). " Command added in JS

    ri_html->add( '</tr>' ).

  ENDMETHOD.


  METHOD render_list.

    DATA: lt_changed_by  TYPE zcl_abapgit_stage_changed_by=>ty_changed_by_tt,
          lv_changed_by  TYPE syuname,
          lo_dot         TYPE REF TO zcl_abapgit_dot_abapgit,
          lt_transports  TYPE zif_abapgit_cts_api=>ty_transport_list,
          ls_transport   LIKE LINE OF lt_transports,
          ls_item_remote TYPE zif_abapgit_definitions=>ty_item.

    FIELD-SYMBOLS: <ls_remote> LIKE LINE OF ms_files-remote,
                   <ls_status> LIKE LINE OF ms_files-status,
                   <ls_local>  LIKE LINE OF ms_files-local.

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.

    ri_html->add( '<table id="stageTab" class="stage_tab w100">' ).

    lo_dot = mi_repo->get_dot_abapgit( ).
    lt_transports = zcl_abapgit_stage_changed_by=>find_transports(
      it_files = ms_files
      io_dot   = lo_dot ).

    " Pre-fetch all transport descriptions in one DB roundtrip before the render
    " loop. Without this, render_transport calls read_description per list item,
    " causing a SELECT SINGLE on E07T for every rendered row.
    DATA(lt_trkorr_pf) = VALUE zif_abapgit_cts_api=>ty_trkorr_tt(
      FOR ls_tran_pf IN lt_transports ( ls_tran_pf-trkorr ) ).
    SORT lt_trkorr_pf.
    DELETE ADJACENT DUPLICATES FROM lt_trkorr_pf.
    zcl_abapgit_factory=>get_cts_api( )->prefetch_descriptions( lt_trkorr_pf ).
    lt_changed_by = zcl_abapgit_stage_changed_by=>find_changed_by(
      it_files      = ms_files
      io_dot        = lo_dot
      it_transports = lt_transports ).

    " Local changes
    LOOP AT ms_files-local ASSIGNING <ls_local>.
      AT FIRST.
        ri_html->add( '<thead>' ).
        ri_html->add( '<tr class="local">' ).
        ri_html->add( '<th class="stage-status"></th>' ). " Diff state
        ri_html->add( '<th class="stage-objtype">Type</th>' ).
        ri_html->add( '<th title="Click filename to see diff">File</th>' ).
        ri_html->add( '<th>Changed by</th>' ).
        ri_html->add( '<th>Transport</th>' ).
        ri_html->add( '<th></th>' ). " Status
        ri_html->add( '<th class="cmd">' ).
        ri_html->add( '<a>add</a>&#x2193; <a>reset</a>&#x2193;' ).
        ri_html->add( '</th>' ).
        ri_html->add( '</tr>' ).
        ri_html->add( '</thead>' ).
        ri_html->add( '<tbody>' ).
      ENDAT.

      lv_changed_by = zcl_abapgit_stage_changed_by=>get_name(
        it_changed_by = lt_changed_by
        is_item       = <ls_local>-item
        iv_path       = <ls_local>-file-path
        iv_filename   = <ls_local>-file-filename ).

      READ TABLE lt_transports INTO ls_transport WITH KEY
        obj_type = <ls_local>-item-obj_type
        obj_name = <ls_local>-item-obj_name.              "#EC CI_SUBRC
      READ TABLE ms_files-status ASSIGNING <ls_status>
        WITH TABLE KEY
          path     = <ls_local>-file-path
          filename = <ls_local>-file-filename.
      ASSERT sy-subrc = 0.

      ri_html->add( render_file(
        iv_context    = 'local'
        is_file       = <ls_local>-file
        is_item       = <ls_local>-item
        is_status     = <ls_status>
        iv_changed_by = lv_changed_by
        iv_transport  = ls_transport-trkorr ) ).

      CLEAR ls_transport.

      AT LAST.
        ri_html->add( '</tbody>' ).
      ENDAT.
    ENDLOOP.

    " Remote changes
    LOOP AT ms_files-remote ASSIGNING <ls_remote>.
      AT FIRST.
        ri_html->add( '<thead>' ).
        ri_html->add( '<tr class="remote">' ).
        ri_html->add( '<th></th>' ). " Diff state
        ri_html->add( '<th></th>' ). " Type
        ri_html->add( '<th colspan="3">Files to remove or non-code</th>' ).
        ri_html->add( '<th></th>' ). " Transport
        ri_html->add( '<th class="cmd">' ).
        ri_html->add( '<a>ignore</a>&#x2193; <a>remove</a>&#x2193; <a>reset</a>&#x2193;' ).
        ri_html->add( '</th>' ).
        ri_html->add( '</tr>' ).
        ri_html->add( '</thead>' ).
        ri_html->add( '<tbody>' ).
      ENDAT.

      READ TABLE ms_files-status ASSIGNING <ls_status>
        WITH TABLE KEY
          path     = <ls_remote>-path
          filename = <ls_remote>-filename.
      ASSERT sy-subrc = 0.

      TRY.
          zcl_abapgit_filename_logic=>file_to_object(
            EXPORTING
              iv_filename = <ls_remote>-filename
              iv_path     = <ls_remote>-path
              io_dot      = lo_dot
            IMPORTING
              es_item     = ls_item_remote ).
          READ TABLE lt_transports INTO ls_transport WITH KEY
            obj_type = ls_item_remote-obj_type
            obj_name = ls_item_remote-obj_name.

          lv_changed_by = zcl_abapgit_stage_changed_by=>get_name(
            it_changed_by = lt_changed_by
            is_item       = ls_item_remote
            iv_path       = <ls_remote>-path
            iv_filename   = <ls_remote>-filename ).
        CATCH zcx_abapgit_exception.
          CLEAR: ls_transport, lv_changed_by.
      ENDTRY.

      ri_html->add( render_file(
        iv_context    = 'remote'
        is_status     = <ls_status>
        is_file       = <ls_remote>
        is_item       = ls_item_remote
        iv_changed_by = lv_changed_by
        iv_transport  = ls_transport-trkorr ) ).

      CLEAR ls_transport.

      AT LAST.
        ri_html->add( '</tbody>' ).
      ENDAT.
    ENDLOOP.

    ri_html->add( '</table>' ).

  ENDMETHOD.


  METHOD render_large_repo_warning.

    DATA lv_count TYPE i.
    DATA lv_text TYPE string.

    lv_count = count_changed_files( ).
    lv_text = |<div class="stage-large-repo-warning">| &&
              |<div><strong>{ lv_count } changed files detected</strong></div>| &&
              |<div>Rendering the full list can take a long time in the embedded browser.</div>| &&
              |<div>Use <a href="#" onclick="document.getElementById('objectSearch').focus(); return false;">Set Filter</a> | &&
              |to narrow the scope, or <a href="sapevent:{ c_action-stage_load_all }">Load All</a> and wait.</div>| &&
              |</div>|.

    ri_html = zcl_abapgit_gui_chunk_lib=>render_warning_banner( lv_text ).

  ENDMETHOD.


  METHOD render_scripts.

    DATA lv_virtual_candidate TYPE string.
    DATA lv_virtual_active TYPE string.

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.

    ri_html->set_title( cl_abap_typedescr=>describe_by_object_ref( me )->get_relative_name( ) ).

    lv_virtual_candidate = COND #( WHEN is_virtual_stage_candidate( ) = abap_true THEN 'true' ELSE 'false' ).
    lv_virtual_active = COND #( WHEN is_virtual_stage_active( ) = abap_true THEN 'true' ELSE 'false' ).

    ri_html->add( 'var gStageParams = {' ).
    ri_html->add( |  seed:            "{ mv_seed }",| ). " Unique page id
    ri_html->add( |  user:            "{ to_lower( sy-uname ) }",| ).
    ri_html->add( |  formAction:      "{ c_action-stage_commit }",| ).
    ri_html->add( |  patchAction:     "{ zif_abapgit_definitions=>c_action-go_patch }",| ).
    ri_html->add( |  stageAllAction:  "{ c_action-stage_all }",| ).
    ri_html->add( |  virtualFilterAction: "{ c_action-stage_virtual_filter }",| ).
    ri_html->add( '  focusFilterKey:  "f",' ).
    ri_html->add( |  virtualCandidate: { lv_virtual_candidate },| ).
    ri_html->add( |  virtualActive:    { lv_virtual_active },| ).
    ri_html->add( |  virtualWindowSize: { get_virtual_window_size( ) },| ).
    ri_html->add( |  changedFileCount:  { count_changed_files( ) },| ).

    ri_html->add( '  ids: {' ).
    ri_html->add( '    stageTab:          "stageTab",' ).
    ri_html->add( '    commitBtn:         "commitBtn",' ).
    ri_html->add( '    patchBtn:          "patchBtn",' ).
    ri_html->add( '    commitAllBtn:      "commitAllButton",' ).
    ri_html->add( '    commitSelectedBtn: "commitSelectedButton",' ).
    ri_html->add( '    commitFilteredBtn: "commitFilteredButton",' ).
    ri_html->add( '    objectSearch:      "objectSearch",' ).
    ri_html->add( '  }' ).

    ri_html->add( '}' ).
    ri_html->add( 'if (!gStageParams.virtualActive) {' ).
    ri_html->add( '  var gHelper = new StageHelper(gStageParams);' ).
    ri_html->add( '}' ).

  ENDMETHOD.


  METHOD stage_all.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF ms_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF ms_files-remote.
    FIELD-SYMBOLS <ls_status> LIKE LINE OF ms_files-status.

    CREATE OBJECT ro_stage.

    LOOP AT ms_files-local ASSIGNING <ls_local>.
      READ TABLE ms_files-status ASSIGNING <ls_status>
        WITH TABLE KEY
          path     = <ls_local>-file-path
          filename = <ls_local>-file-filename.
      ASSERT sy-subrc = 0.

      ro_stage->add(
        iv_path     = <ls_local>-file-path
        iv_filename = <ls_local>-file-filename
        is_status   = <ls_status>
        iv_data     = <ls_local>-file-data ).
    ENDLOOP.

    LOOP AT ms_files-remote ASSIGNING <ls_remote>.
      READ TABLE ms_files-status ASSIGNING <ls_status>
        WITH TABLE KEY
          path     = <ls_remote>-path
          filename = <ls_remote>-filename.
      ASSERT sy-subrc = 0.

      IF <ls_status>-lstate = zif_abapgit_definitions=>c_state-deleted
        AND <ls_status>-rstate = zif_abapgit_definitions=>c_state-unchanged.

        ro_stage->rm(
          iv_path     = <ls_remote>-path
          iv_filename = <ls_remote>-filename
          is_status   = <ls_status> ).
      ENDIF.

    ENDLOOP.

  ENDMETHOD.


  METHOD stage_selected.

    " ORTEC: indexed lookups instead of LCL_SELECTED, which scans the status per selected file
    " (TIME_OUT with ~14,000 selected files in the OS4 repository)
    ro_stage = zcl_abapgit_ortec_stage_select=>stage_selected(
                 io_files  = ii_event->form_data( )
                 it_status = ms_files-status
                 it_local  = ms_files-local ).

  ENDMETHOD.


  METHOD switch_branch.

    DATA ls_branch TYPE zif_abapgit_git_definitions=>ty_git_branch.

    IF io_picklist IS NOT BOUND.

      mo_popup_picklist = zcl_abapgit_popup_branch_list=>create(
        iv_url             = mi_repo_online->get_url( )
        iv_default_branch  = zcl_abapgit_git_branch_utils=>get_display_name(
                               mi_repo_online->get_selected_branch( ) )
        iv_show_new_option = abap_true
        iv_description     = 'Select the branch to switch to'
        iv_button_label    = 'Switch to'
        )->create_picklist(
        )->set_id( zif_abapgit_definitions=>c_action-git_branch_switch
        )->set_in_page( ).

    ELSEIF io_picklist->was_cancelled( ) = abap_false.

      io_picklist->get_result_item( CHANGING cs_selected = ls_branch ).
      IF ls_branch IS NOT INITIAL.
        zcl_abapgit_services_git=>switch_branch(
          iv_key    = mi_repo->get_key( )
          is_branch = ls_branch ).
        mi_repo->refresh( abap_true ).
        init_files( ).
      ENDIF.

    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_gui_event_handler~on_event.

    DATA: lo_stage  TYPE REF TO zcl_abapgit_stage.

    CASE ii_event->mv_action.
      WHEN c_action-stage_all.

        lo_stage = stage_all( ).

        rs_handled-page = zcl_abapgit_gui_page_commit=>create(
          ii_repo_online = mi_repo_online
          io_stage       = lo_stage
          iv_sci_result  = mv_sci_result ).

        rs_handled-state = zcl_abapgit_gui=>c_event_state-new_page.

      WHEN c_action-stage_commit.

        lo_stage = stage_selected( ii_event ).

        rs_handled-page = zcl_abapgit_gui_page_commit=>create(
          ii_repo_online = mi_repo_online
          io_stage       = lo_stage
          iv_sci_result  = mv_sci_result ).

        rs_handled-state = zcl_abapgit_gui=>c_event_state-new_page.

      WHEN c_action-stage_filter.

        mv_filter_value = ii_event->form_data( )->get( 'filterValue' ).
        mv_load_all = abap_false.
        mv_virtual_offset = 0.
        init_files( ).
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_virtual_filter.

        mv_filter_value = ii_event->form_data( )->get( 'filterValue' ).
        " ORTEC: the virtual list filters the complete file set itself; reload only a
        " pre-filtered set, so typing does not recompute the stage and its transports
        mv_load_all = abap_true.
        IF mv_files_complete = abap_false.
          init_files( ).
        ENDIF.
        mv_virtual_offset = 0.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_transport_filter.

        mv_transport_filter = zcl_abapgit_ortec_git_stage=>normalize_transport_filter(
          ii_event->form_data( )->get( 'transportFilter' ) ).
        mv_load_all = abap_true.
        IF mv_files_complete = abap_false.
          init_files( ).
        ENDIF.
        mv_virtual_offset = 0.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_size.

        zcl_abapgit_ortec_git_stage=>set_page_size( zcl_abapgit_ortec_git_stage=>normalize_page_size(
          ii_event->form_data( )->get( 'pageSize' ) ) ).
        " Stay on the page that contains the first file shown so far
        DATA(lv_new_window_size) = get_virtual_window_size( ).
        mv_virtual_offset = ( mv_virtual_offset DIV lv_new_window_size ) * lv_new_window_size.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_prev.

        mv_virtual_offset = nmax( val1 = 0 val2 = mv_virtual_offset - get_virtual_window_size( ) ).
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_first.

        mv_virtual_offset = 0.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_next.

        DATA(lv_stage_file_count_next) = get_virtual_total( ).
        IF mv_virtual_offset + get_virtual_window_size( ) < lv_stage_file_count_next.
          mv_virtual_offset = mv_virtual_offset + get_virtual_window_size( ).
        ENDIF.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_last.

        " First row of the last page, so the page boundaries stay the same as with Next
        DATA(lv_stage_file_count_last) = get_virtual_total( ).
        DATA(lv_last_offset) = ( ( lv_stage_file_count_last - 1 ) DIV get_virtual_window_size( ) )
                               * get_virtual_window_size( ).
        mv_virtual_offset = nmax( val1 = 0 val2 = lv_last_offset ).
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN c_action-stage_page_jump.

        DATA(lv_jump_query) = ii_event->form_data( )->get( 'pageQuery' ).
        IF lv_jump_query IS NOT INITIAL.
          DATA lv_query_offset TYPE i.
          CALL METHOD zcl_abapgit_ortec_git_stage=>('FIND_JUMP_OFFSET')
            EXPORTING
              ii_repo           = mi_repo
              it_files          = ms_files
              iv_query          = lv_jump_query
              iv_window_size    = get_virtual_window_size( )
              iv_current_offset = mv_virtual_offset
            RECEIVING
              rv_offset         = lv_query_offset.
          IF lv_query_offset >= 0.
            mv_virtual_offset = lv_query_offset.
          ENDIF.
        ELSE.
          DATA(lv_jump_offset_str) = ii_event->form_data( )->get( 'pageOffset' ).
          DATA lv_jump_offset TYPE i.
          TRY.
              lv_jump_offset = CONV i( lv_jump_offset_str ).
            CATCH cx_sy_conversion_no_number.
              lv_jump_offset = 0.
          ENDTRY.
          mv_virtual_offset = nmax( val1 = 0 val2 = lv_jump_offset ).
        ENDIF.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.

      WHEN zif_abapgit_definitions=>c_action-go_patch.                         " Go Patch page

        lo_stage = stage_selected( ii_event ).
        rs_handled-page  = get_page_patch( lo_stage ).
        rs_handled-state = zcl_abapgit_gui=>c_event_state-new_page.

      WHEN c_action-stage_refresh.
        " ORTEC: the virtual list filters itself (object, user, transport), so an active
        " filter such as "My Changes" must not become an object name pre-filter
        mv_load_all = boolc( is_virtual_stage_active( ) = abap_true ).
        mv_virtual_offset = 0.
        mi_repo->refresh( abap_true ).
        init_files( ).
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.
      WHEN zif_abapgit_definitions=>c_action-git_branch_switch.
        mv_load_all = boolc( is_virtual_stage_active( ) = abap_true ).
        mv_virtual_offset = 0.
        switch_branch( ). " Uniformly handle state below
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.
    ENDCASE.

    IF mo_popup_picklist IS BOUND. " Uniform popup state handling
      " This should happen only for a new popup because
      " on the first re-render main component event handling is blocked
      " and not called again until the popup destruction
      IF mo_popup_picklist->is_in_page( ) = abap_true.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-re_render.
      ELSE.
        rs_handled-state = zcl_abapgit_gui=>c_event_state-new_page.
        rs_handled-page  = zcl_abapgit_gui_page_hoc=>create(
          ii_child_component = mo_popup_picklist
          iv_show_as_modal   = abap_true ).
      ENDIF.
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_gui_hotkeys~get_hotkey_actions.

    DATA ls_hotkey_action LIKE LINE OF rt_hotkey_actions.

    ls_hotkey_action-ui_component = 'Stage'.
    ls_hotkey_action-description  = |Commit|.
    ls_hotkey_action-action       = 'submitCommit'. " JS function in StageHelper
    ls_hotkey_action-hotkey       = |c|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

    ls_hotkey_action-description  = |Patch|.
    ls_hotkey_action-action       = 'submitPatch'. " JS function in StageHelper
    ls_hotkey_action-hotkey       = |p|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

    ls_hotkey_action-description  = |Diff|.
    ls_hotkey_action-action       = zif_abapgit_definitions=>c_action-go_repo_diff.
    ls_hotkey_action-hotkey       = |d|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

    ls_hotkey_action-description  = |Refresh|.
    ls_hotkey_action-action       = c_action-stage_refresh.
    ls_hotkey_action-hotkey       = |r|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

    " registered/handled in js
    ls_hotkey_action-description = |Focus filter|.
    ls_hotkey_action-action = `#`.
    ls_hotkey_action-hotkey = |f|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

    ls_hotkey_action-description = |Filter changed by me|.
    ls_hotkey_action-action      = 'onFilterMe'. " JS function in StageHelper
    ls_hotkey_action-hotkey      = |m|.
    INSERT ls_hotkey_action INTO TABLE rt_hotkey_actions.

  ENDMETHOD.


  METHOD zif_abapgit_gui_menu_provider~get_menu.

    DATA: lv_local_count    TYPE i,
          lv_commit_all_txt TYPE string,
          lv_patch_all_txt  TYPE string.

    ro_toolbar = zcl_abapgit_html_toolbar=>create( 'toolbar-staging' ).

    IF lines( ms_files-local ) > 0 OR lines( ms_files-remote ) > 0.
      lv_local_count = count_default_files_to_commit( ).
      lv_patch_all_txt = |Patch|.
      IF lv_local_count > 0.
        lv_commit_all_txt = |Add All and Commit ({ lv_local_count })|.
        lv_patch_all_txt  = |Patch All ({ lv_local_count })|.
        " Otherwise commit is empty, but the element (id) is preserved for JS
      ENDIF.

      IF is_virtual_stage_active( ) = abap_false.
        " ORTEC virtual stage renders its commit actions above the list
        ro_toolbar->add(
          iv_txt = lv_commit_all_txt
          iv_typ = zif_abapgit_html=>c_action_type-onclick
          iv_id  = |commitBtn|
          iv_opt = zif_abapgit_html=>c_html_opt-strong
        )->add(
          iv_txt = ``
          iv_typ = zif_abapgit_html=>c_action_type-separator ).
      ENDIF.

      ro_toolbar->add(
        iv_txt = lv_patch_all_txt
        iv_typ = zif_abapgit_html=>c_action_type-onclick
        iv_id  = |patchBtn|
        iv_opt = zif_abapgit_html=>c_html_opt-strong
      )->add(
        iv_txt = ``
        iv_typ = zif_abapgit_html=>c_action_type-separator
      )->add(
        iv_txt = |Diff|
        iv_act = |{ zif_abapgit_definitions=>c_action-go_repo_diff }?key={ mi_repo->get_key( ) }|
      )->add(
        iv_txt = 'Refresh'
        iv_act = |{ c_action-stage_refresh }|
      )->add(
        iv_txt = |Back|
        iv_act = zif_abapgit_definitions=>c_action-go_back ).
    ENDIF.

  ENDMETHOD.


  METHOD zif_abapgit_gui_renderable~render.

    handle_picklist_state( ).

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.

    ri_html->add( '<div class="repo">' ).
    ri_html->add( zcl_abapgit_gui_chunk_lib=>render_repo_top(
      ii_repo               = mi_repo
      iv_show_commit        = abap_false
      iv_interactive_branch = abap_true
      iv_sci_result         = mv_sci_result ) ).
    ri_html->add( zcl_abapgit_gui_chunk_lib=>render_main_language_warning(
      mi_repo->get_dot_abapgit( )->get_main_language( ) ) ).

    ri_html->add( '<div class="stage-container">' ).
    ri_html->add( render_actions( ) ).
    IF is_large_repo_gate_active( ) = abap_true AND c_use_standard_stage = abap_true.
      ri_html->add( render_large_repo_warning( ) ).
    ELSEIF is_virtual_stage_active( ) = abap_true.
      ri_html->add( zcl_abapgit_ortec_git_stage=>render_virtual_list(
        ii_repo                    = mi_repo
        it_files                   = ms_files
        iv_window_size             = get_virtual_window_size( )
        iv_offset                  = mv_virtual_offset
        iv_total_count             = count_changed_files( )
        iv_first_action            = c_action-stage_page_first
        iv_prev_action             = c_action-stage_page_prev
        iv_next_action             = c_action-stage_page_next
        iv_last_action             = c_action-stage_page_last
        iv_jump_action             = c_action-stage_page_jump
        iv_filter_value            = mv_filter_value
        iv_transport_filter        = mv_transport_filter
        iv_page_size               = zcl_abapgit_ortec_git_stage=>get_page_size( )
        iv_list_size               = get_list_size( )
        iv_page_size_action        = c_action-stage_page_size
        iv_transport_filter_action = c_action-stage_transport_filter ) ).
    ELSE.
      ri_html->add( render_list( ) ).
    ENDIF.
    ri_html->add( '</div>' ).

    ri_html->add( '</div>' ).

    register_deferred_script( render_scripts( ) ).
    IF is_virtual_stage_active( ) = abap_true.
      register_deferred_script( zcl_abapgit_ortec_git_stage=>render_virtual_adapter_script(
        iv_window_size = get_virtual_window_size( ) ) ).
    ENDIF.

    IF mo_popup_picklist IS NOT BOUND OR mo_popup_picklist->is_in_page( ) = abap_false.
      register_handlers( ).
    ELSEIF mo_popup_picklist->is_in_page( ) = abap_true.
      " Block usual page events if the popup is an in-page popup
      ri_html->add( zcl_abapgit_gui_in_page_modal=>create( mo_popup_picklist ) ).
    ENDIF.

  ENDMETHOD.
ENDCLASS.
