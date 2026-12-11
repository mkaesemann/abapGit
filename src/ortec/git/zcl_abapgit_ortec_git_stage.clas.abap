CLASS zcl_abapgit_ortec_git_stage DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC .

  PUBLIC SECTION.
    CONSTANTS c_default_window_size TYPE i VALUE 150.

    CLASS-METHODS is_virtual_active
      IMPORTING
        !iv_changed_file_count TYPE i
        !iv_load_all           TYPE abap_bool
        !iv_threshold          TYPE i
      RETURNING
        VALUE(rv_active)       TYPE abap_bool.

    CLASS-METHODS find_jump_offset
      IMPORTING
        !ii_repo           TYPE REF TO zif_abapgit_repo
        !it_files          TYPE zif_abapgit_definitions=>ty_stage_files
        !iv_query          TYPE string
        !iv_window_size    TYPE i
        !iv_current_offset TYPE i DEFAULT 0
      RETURNING
        VALUE(rv_offset)   TYPE i.

    CLASS-METHODS render_virtual_list
      IMPORTING
        !ii_repo         TYPE REF TO zif_abapgit_repo
        !it_files        TYPE zif_abapgit_definitions=>ty_stage_files
        !iv_window_size  TYPE i DEFAULT c_default_window_size
        !iv_offset       TYPE i DEFAULT 0
        !iv_total_count  TYPE i OPTIONAL
        !iv_first_action TYPE string OPTIONAL
        !iv_prev_action  TYPE string OPTIONAL
        !iv_next_action  TYPE string OPTIONAL
        !iv_last_action  TYPE string OPTIONAL
        !iv_jump_action  TYPE string OPTIONAL
        !iv_filter_value TYPE string OPTIONAL
      RETURNING
        VALUE(ri_html)   TYPE REF TO zif_abapgit_html
      RAISING
        zcx_abapgit_exception.

    CLASS-METHODS render_virtual_adapter_script
      IMPORTING
        !iv_window_size TYPE i DEFAULT c_default_window_size
      RETURNING
        VALUE(ri_html)  TYPE REF TO zif_abapgit_html.

    CLASS-METHODS has_stage_cache
      IMPORTING
        !iv_repo_key    TYPE string
      RETURNING
        VALUE(rv_valid) TYPE abap_bool.

    CLASS-METHODS cache_stage_files
      IMPORTING
        !iv_repo_key TYPE string
        !is_files    TYPE zif_abapgit_definitions=>ty_stage_files.

    CLASS-METHODS restore_stage_files
      IMPORTING
        !iv_repo_key    TYPE string
      RETURNING
        VALUE(rs_files) TYPE zif_abapgit_definitions=>ty_stage_files.

    CLASS-METHODS reset_caches.
  PROTECTED SECTION.
  PRIVATE SECTION.
    TYPES:
      BEGIN OF ty_filter_cache_s,
        repo_key   TYPE string,
        valid      TYPE abap_bool,
        transports TYPE zif_abapgit_cts_api=>ty_transport_list,
        changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt,
      END OF ty_filter_cache_s.
    TYPES:
      BEGIN OF ty_stage_cache_meta_s,
        repo_key TYPE string,
        valid    TYPE abap_bool,
      END OF ty_stage_cache_meta_s.

    " Survives across filter round-trips; keyed by repo_key to auto-invalidate on repo switch.
    CLASS-DATA gs_filter_cache TYPE ty_filter_cache_s.
    CLASS-DATA gs_stage_cache_meta TYPE ty_stage_cache_meta_s.
    CONSTANTS c_stage_cache_max_files TYPE i VALUE 5000.

    CLASS-METHODS find_changed_by
      IMPORTING
        !ii_repo             TYPE REF TO zif_abapgit_repo
        !it_files            TYPE zif_abapgit_definitions=>ty_stage_files
        !it_transports       TYPE zif_abapgit_cts_api=>ty_transport_list
      RETURNING
        VALUE(rt_changed_by) TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.

    CLASS-METHODS find_transports
      IMPORTING
        !ii_repo             TYPE REF TO zif_abapgit_repo
        !it_files            TYPE zif_abapgit_definitions=>ty_stage_files
      RETURNING
        VALUE(rt_transports) TYPE zif_abapgit_cts_api=>ty_transport_list.

    CLASS-METHODS render_stage_data_json
      IMPORTING
        !ii_repo       TYPE REF TO zif_abapgit_repo
        !it_files      TYPE zif_abapgit_definitions=>ty_stage_files
        !it_transports TYPE zif_abapgit_cts_api=>ty_transport_list
        !it_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt
      EXPORTING
        !ev_json       TYPE string
        !ev_event_html TYPE string
      RAISING
        zcx_abapgit_exception.

    CLASS-METHODS append_json_field
      IMPORTING
        !iv_name  TYPE string
        !iv_value TYPE csequence
        !iv_last  TYPE abap_bool OPTIONAL
      CHANGING
        !cv_json  TYPE string.

    CLASS-METHODS escape_json_string
      IMPORTING
        !iv_value         TYPE csequence
      RETURNING
        VALUE(rv_escaped) TYPE string.
ENDCLASS.



CLASS zcl_abapgit_ortec_git_stage IMPLEMENTATION.


  METHOD append_json_field.

    cv_json = cv_json && |"{ iv_name }":"{ escape_json_string( iv_value ) }"|.
    IF iv_last = abap_false.
      cv_json = cv_json && ','.
    ENDIF.

  ENDMETHOD.


  METHOD escape_json_string.

    rv_escaped = escape(
      val    = iv_value
      format = cl_abap_format=>e_json_string ).
    REPLACE ALL OCCURRENCES OF `</` IN rv_escaped WITH `<\/`.

  ENDMETHOD.


  METHOD find_transports.

    DATA li_cts_api TYPE REF TO zif_abapgit_cts_api.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_items_tt.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA lo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF it_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF it_files-remote.

    li_cts_api = zcl_abapgit_factory=>get_cts_api( ).

    TRY.
        LOOP AT it_files-local ASSIGNING <ls_local> WHERE item IS NOT INITIAL.
          IF li_cts_api->is_chrec_possible_for_package( <ls_local>-item-devclass ) = abap_false.
            RETURN.
          ENDIF.
          APPEND <ls_local>-item TO lt_items.
        ENDLOOP.

        lo_dot = ii_repo->get_dot_abapgit( ).
        LOOP AT it_files-remote ASSIGNING <ls_remote> WHERE filename IS NOT INITIAL.
          zcl_abapgit_filename_logic=>file_to_object(
            EXPORTING
              iv_filename = <ls_remote>-filename
              iv_path     = <ls_remote>-path
              io_dot      = lo_dot
            IMPORTING
              es_item     = ls_item ).
          IF ls_item IS INITIAL.
            CONTINUE.
          ENDIF.
          APPEND ls_item TO lt_items.
        ENDLOOP.

        SORT lt_items BY obj_type obj_name.
        DELETE ADJACENT DUPLICATES FROM lt_items COMPARING obj_type obj_name.

        rt_transports = li_cts_api->get_transports_for_list( lt_items ).

      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

  ENDMETHOD.


  METHOD find_changed_by.

    DATA: ls_local             LIKE LINE OF it_files-local,
          ls_remote            LIKE LINE OF it_files-remote,
          ls_changed_by        LIKE LINE OF rt_changed_by,
          lt_changed_by_remote LIKE rt_changed_by,
          ls_item              TYPE zif_abapgit_definitions=>ty_item,
          lv_transport         LIKE LINE OF it_transports,
          lv_user              TYPE uname.

    FIELD-SYMBOLS <ls_changed_by> LIKE LINE OF lt_changed_by_remote.

    TRY.
        rt_changed_by = zcl_abapgit_cts_integration=>find_changed_by(
          ii_repo       = ii_repo
          it_files      = it_files
          it_transports = it_transports ).
        RETURN.
      CATCH cx_root ##NO_HANDLER.
    ENDTRY.

    LOOP AT it_files-local INTO ls_local WHERE NOT item IS INITIAL.
      ls_changed_by-item = ls_local-item.
      ls_changed_by-path = ls_local-file-path.
      ls_changed_by-filename = ls_local-file-filename.
      ls_changed_by-name = zcl_abapgit_objects=>changed_by(
        is_item     = ls_local-item
        iv_filename = ls_local-file-filename ).
      INSERT ls_changed_by INTO TABLE rt_changed_by.
    ENDLOOP.

    LOOP AT it_files-remote INTO ls_remote WHERE filename IS NOT INITIAL.
      " Start empty: a remote file must not inherit the user of the previous file
      CLEAR ls_changed_by.
      TRY.
          zcl_abapgit_filename_logic=>file_to_object(
            EXPORTING
              iv_filename = ls_remote-filename
              iv_path     = ls_remote-path
              io_dot      = ii_repo->get_dot_abapgit( )
            IMPORTING
              es_item     = ls_item ).
          ls_changed_by-item = ls_item.
          ls_changed_by-path = ls_remote-path.
          ls_changed_by-filename = ls_remote-filename.
          INSERT ls_changed_by INTO TABLE lt_changed_by_remote.
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.
    ENDLOOP.

    LOOP AT lt_changed_by_remote ASSIGNING <ls_changed_by>.
      CLEAR lv_transport.
      READ TABLE it_transports WITH KEY
        obj_type = <ls_changed_by>-item-obj_type
        obj_name = <ls_changed_by>-item-obj_name
        INTO lv_transport.
      IF sy-subrc = 0.
        lv_user = zcl_abapgit_factory=>get_cts_api( )->read_user( lv_transport-trkorr ).
        IF lv_user IS NOT INITIAL.
          <ls_changed_by>-name = lv_user.
        ENDIF.
      ENDIF.
      IF <ls_changed_by>-name IS INITIAL.
        <ls_changed_by>-name = zcl_abapgit_objects_super=>c_user_unknown.
      ENDIF.
    ENDLOOP.

    INSERT LINES OF lt_changed_by_remote INTO TABLE rt_changed_by.

  ENDMETHOD.


  METHOD is_virtual_active.

    rv_active = boolc( iv_changed_file_count > iv_threshold ).

  ENDMETHOD.


  METHOD find_jump_offset.

    DATA lv_query TYPE string.
    DATA lv_match TYPE string.
    DATA lv_haystack TYPE string.
    DATA lv_idx TYPE i VALUE 0.
    DATA lv_total TYPE i.
    DATA lv_page_start TYPE i.
    DATA lv_start_idx TYPE i.
    DATA lv_first_after TYPE i VALUE -1.
    DATA lv_first_before TYPE i VALUE -1.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA lo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF it_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF it_files-remote.

    rv_offset = -1.

    lv_query = to_upper( iv_query ).
    SHIFT lv_query LEFT DELETING LEADING space.
    SHIFT lv_query RIGHT DELETING TRAILING space.
    IF lv_query IS INITIAL OR iv_window_size <= 0.
      RETURN.
    ENDIF.

    lv_match = lv_query.
    REPLACE ALL OCCURRENCES OF '*' IN lv_match WITH ''.
    IF lv_match IS INITIAL.
      RETURN.
    ENDIF.

    lv_total = lines( it_files-local ) + lines( it_files-remote ).
    IF lv_total <= 0.
      RETURN.
    ENDIF.

    lo_dot = ii_repo->get_dot_abapgit( ).

    " Search-next semantics: start at the first row of the NEXT page
    lv_page_start = ( nmax( val1 = 0 val2 = iv_current_offset ) DIV iv_window_size ) * iv_window_size.
    lv_start_idx = lv_page_start + iv_window_size.
    IF lv_start_idx >= lv_total.
      lv_start_idx = 0.
    ENDIF.

    LOOP AT it_files-local ASSIGNING <ls_local>.
      lv_haystack = to_upper(
        |{ <ls_local>-item-obj_type } { <ls_local>-item-obj_name } { <ls_local>-item-devclass } { <ls_local>-file-path } { <ls_local>-file-filename }| ).
      IF lv_haystack CS lv_match.
        IF lv_idx >= lv_start_idx AND lv_first_after < 0.
          lv_first_after = lv_idx.
        ELSEIF lv_idx < lv_start_idx AND lv_first_before < 0.
          lv_first_before = lv_idx.
        ENDIF.
      ENDIF.
      lv_idx = lv_idx + 1.
    ENDLOOP.

    LOOP AT it_files-remote ASSIGNING <ls_remote>.
      CLEAR ls_item.
      TRY.
          zcl_abapgit_filename_logic=>file_to_object(
            EXPORTING
              iv_filename = <ls_remote>-filename
              iv_path     = <ls_remote>-path
              io_dot      = lo_dot
            IMPORTING
              es_item     = ls_item ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.

      lv_haystack = to_upper(
        |{ ls_item-obj_type } { ls_item-obj_name } { <ls_remote>-path } { <ls_remote>-filename }| ).
      IF lv_haystack CS lv_match.
        IF lv_idx >= lv_start_idx AND lv_first_after < 0.
          lv_first_after = lv_idx.
        ELSEIF lv_idx < lv_start_idx AND lv_first_before < 0.
          lv_first_before = lv_idx.
        ENDIF.
      ENDIF.
      lv_idx = lv_idx + 1.
    ENDLOOP.

    IF lv_first_after >= 0.
      rv_offset = ( lv_first_after DIV iv_window_size ) * iv_window_size.
    ELSEIF lv_first_before >= 0.
      rv_offset = ( lv_first_before DIV iv_window_size ) * iv_window_size.
    ENDIF.

  ENDMETHOD.


  METHOD render_stage_data_json.

    DATA lv_first TYPE abap_bool VALUE abap_true.
    DATA lt_rows TYPE string_table.
    DATA lv_row TYPE string.
    DATA lv_key TYPE string.
    DATA lv_filename TYPE string.
    DATA lv_diff_action TYPE string.
    DATA lv_diff_bridge_action TYPE string.
    DATA lv_state_html TYPE string.
    DATA lv_transport_html TYPE string.
    DATA lv_transport_action TYPE string.
    DATA lv_transport_event_id TYPE string.
    DATA lv_user_action TYPE string.
    DATA lv_diff_event_id TYPE string.
    DATA lv_user_event_id TYPE string.
    DATA lv_event_index TYPE i.
    DATA li_event_html TYPE REF TO zif_abapgit_html.
    DATA ls_changed_by LIKE LINE OF it_changed_by.
    DATA ls_transport LIKE LINE OF it_transports.
    DATA ls_item_remote TYPE zif_abapgit_definitions=>ty_item.
    DATA lo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF it_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF it_files-remote.
    FIELD-SYMBOLS <ls_status> LIKE LINE OF it_files-status.

    lo_dot = ii_repo->get_dot_abapgit( ).
    li_event_html = zcl_abapgit_html=>create( ).

    LOOP AT it_files-local ASSIGNING <ls_local>.
      CLEAR: ls_changed_by, ls_transport, lv_diff_action, lv_diff_bridge_action,
             lv_transport_html, lv_transport_action, lv_transport_event_id,
             lv_user_action, lv_diff_event_id, lv_user_event_id.
      READ TABLE it_files-status ASSIGNING <ls_status>
        WITH TABLE KEY path = <ls_local>-file-path filename = <ls_local>-file-filename.
      ASSERT sy-subrc = 0.
      READ TABLE it_changed_by INTO ls_changed_by WITH TABLE KEY
        item = <ls_local>-item path = <ls_local>-file-path filename = <ls_local>-file-filename.
      IF sy-subrc <> 0.
        READ TABLE it_changed_by INTO ls_changed_by WITH KEY item = <ls_local>-item.
      ENDIF.
      READ TABLE it_transports INTO ls_transport WITH KEY
        obj_type = <ls_local>-item-obj_type obj_name = <ls_local>-item-obj_name.

      lv_key = <ls_local>-file-path && <ls_local>-file-filename.
      lv_filename = lv_key.
      lv_diff_action = |{ zif_abapgit_definitions=>c_action-go_file_diff }?| &&
        zcl_abapgit_html_action_utils=>file_encode( iv_key = ii_repo->get_key( ) ig_file = <ls_local>-file ).
      " The regular action is URL-encoded for abapGit routing. The real WebGUI
      " bridge anchor must receive raw values because ITS encodes it exactly once;
      " reusing lv_diff_action leaves namespace '#' characters encoded as '%23'.
      lv_diff_bridge_action = |{ zif_abapgit_definitions=>c_action-go_file_diff }| &&
        |?KEY={ ii_repo->get_key( ) }| &&
        |&PATH={ <ls_local>-file-path }| &&
        |&FILENAME={ <ls_local>-file-filename }|.
      lv_state_html = zcl_abapgit_gui_chunk_lib=>render_item_state(
        iv_lstate = <ls_status>-lstate iv_rstate = <ls_status>-rstate ).
      IF ls_changed_by-name IS NOT INITIAL.
        lv_user_action = |{ zif_abapgit_definitions=>c_action-jump_user }?user={ ls_changed_by-name }|.
      ENDIF.
      " Keep the user SAP event target in real HTML, not serialized JavaScript.
      IF lv_user_action IS NOT INITIAL.
        lv_event_index = lv_event_index + 1.
        lv_user_event_id = |stageVirtualEvent{ lv_event_index }|.
        li_event_html->add_a( iv_txt = 'event' iv_act = lv_user_action iv_typ = zif_abapgit_html=>c_action_type-sapevent iv_id = lv_user_event_id ).
      ENDIF.
      " Real HTML bridge anchors are transformed safely by WebGUI; do not move them into JavaScript data.
      lv_event_index = lv_event_index + 1.
      lv_diff_event_id = |stageVirtualEvent{ lv_event_index }|.
      li_event_html->add_a(
        iv_txt = 'event'
        iv_act = lv_diff_bridge_action
        iv_typ = zif_abapgit_html=>c_action_type-sapevent
        iv_id  = lv_diff_event_id ).
      IF ls_transport-trkorr IS NOT INITIAL.
        lv_transport_action = |{ zif_abapgit_definitions=>c_action-jump_transport }?transport={ ls_transport-trkorr }|.
        IF <ls_local>-item-obj_type IS NOT INITIAL AND <ls_local>-item-obj_name IS NOT INITIAL.
          lv_transport_action = lv_transport_action &&
            |&type={ <ls_local>-item-obj_type }&name={ <ls_local>-item-obj_name }|.
        ENDIF.
        lv_event_index = lv_event_index + 1.
        lv_transport_event_id = |stageVirtualEvent{ lv_event_index }|.
        " WebGUI mangles sapevent hrefs embedded in JSON; bridge via a real hidden anchor instead.
        li_event_html->add_a( iv_txt = 'event' iv_act = lv_transport_action iv_typ = zif_abapgit_html=>c_action_type-sapevent iv_id = lv_transport_event_id ).
      ENDIF.
      TRY.
          lv_transport_html = zcl_abapgit_gui_chunk_lib=>render_transport(
            iv_transport   = ls_transport-trkorr
            iv_obj_type    = <ls_local>-item-obj_type
            iv_obj_name    = <ls_local>-item-obj_name
            iv_interactive = abap_false )->render( ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.

      IF lv_first = abap_true.
        lv_first = abap_false.
      ENDIF.

      lv_row = '{'.
      append_json_field( EXPORTING iv_name = 'key' iv_value = lv_key CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'context' iv_value = 'local' CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'path' iv_value = <ls_local>-file-path CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'filename' iv_value = <ls_local>-file-filename CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'objType' iv_value = <ls_local>-item-obj_type CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'objName' iv_value = <ls_local>-item-obj_name CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'displayName' iv_value = lv_filename CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'diffAction' iv_value = lv_diff_action CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'diffEventId' iv_value = lv_diff_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'changedBy' iv_value = ls_changed_by-name CHANGING cv_json = lv_row ).
      " Do not embed this SAP event anchor in JavaScript data: WebGUI rewrites it
      " after JSON escaping and corrupts the surrounding script.
      append_json_field( EXPORTING iv_name = 'userAction' iv_value = lv_user_action CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'userEventId' iv_value = lv_user_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transport' iv_value = ls_transport-trkorr CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'lstate' iv_value = <ls_status>-lstate CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'rstate' iv_value = <ls_status>-rstate CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'stateHtml' iv_value = lv_state_html CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transportHtml' iv_value = lv_transport_html CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transportEventId' iv_value = lv_transport_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'defaultMethod' iv_value = zif_abapgit_definitions=>c_method-add iv_last = abap_true CHANGING cv_json = lv_row ).
      lv_row = lv_row && '}'.
      APPEND lv_row TO lt_rows.
    ENDLOOP.

    LOOP AT it_files-remote ASSIGNING <ls_remote>.
      CLEAR: ls_changed_by, ls_transport, ls_item_remote, lv_diff_action,
             lv_diff_bridge_action, lv_transport_html, lv_transport_action,
             lv_transport_event_id, lv_user_action,
             lv_diff_event_id, lv_user_event_id.
      READ TABLE it_files-status ASSIGNING <ls_status>
        WITH TABLE KEY path = <ls_remote>-path filename = <ls_remote>-filename.
      ASSERT sy-subrc = 0.
      TRY.
          zcl_abapgit_filename_logic=>file_to_object(
            EXPORTING iv_filename = <ls_remote>-filename iv_path = <ls_remote>-path io_dot = lo_dot
            IMPORTING es_item = ls_item_remote ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.
      READ TABLE it_transports INTO ls_transport WITH KEY
        obj_type = ls_item_remote-obj_type obj_name = ls_item_remote-obj_name.
      READ TABLE it_changed_by INTO ls_changed_by WITH TABLE KEY
        item = ls_item_remote path = <ls_remote>-path filename = <ls_remote>-filename.
      IF sy-subrc <> 0.
        READ TABLE it_changed_by INTO ls_changed_by WITH KEY item = ls_item_remote.
      ENDIF.

      lv_key = <ls_remote>-path && <ls_remote>-filename.
      lv_filename = lv_key.
      lv_state_html = zcl_abapgit_gui_chunk_lib=>render_item_state(
        iv_lstate = <ls_status>-lstate iv_rstate = <ls_status>-rstate ).
      IF ls_changed_by-name IS NOT INITIAL.
        lv_user_action = |{ zif_abapgit_definitions=>c_action-jump_user }?user={ ls_changed_by-name }|.
      ENDIF.
      IF lv_user_action IS NOT INITIAL.
        lv_event_index = lv_event_index + 1.
        lv_user_event_id = |stageVirtualEvent{ lv_event_index }|.
        li_event_html->add_a( iv_txt = 'event' iv_act = lv_user_action iv_typ = zif_abapgit_html=>c_action_type-sapevent iv_id = lv_user_event_id ).
      ENDIF.
      IF ls_transport-trkorr IS NOT INITIAL.
        lv_transport_action = |{ zif_abapgit_definitions=>c_action-jump_transport }?transport={ ls_transport-trkorr }|.
        IF ls_item_remote-obj_type IS NOT INITIAL AND ls_item_remote-obj_name IS NOT INITIAL.
          lv_transport_action = lv_transport_action &&
            |&type={ ls_item_remote-obj_type }&name={ ls_item_remote-obj_name }|.
        ENDIF.
        lv_event_index = lv_event_index + 1.
        lv_transport_event_id = |stageVirtualEvent{ lv_event_index }|.
        " WebGUI mangles sapevent hrefs embedded in JSON; bridge via a real hidden anchor instead.
        li_event_html->add_a( iv_txt = 'event' iv_act = lv_transport_action iv_typ = zif_abapgit_html=>c_action_type-sapevent iv_id = lv_transport_event_id ).
      ENDIF.
      TRY.
          lv_transport_html = zcl_abapgit_gui_chunk_lib=>render_transport(
            iv_transport   = ls_transport-trkorr
            iv_obj_type    = ls_item_remote-obj_type
            iv_obj_name    = ls_item_remote-obj_name
            iv_interactive = abap_false )->render( ).
        CATCH zcx_abapgit_exception ##NO_HANDLER.
      ENDTRY.

      IF lv_first = abap_true.
        lv_first = abap_false.
      ENDIF.

      lv_row = '{'.
      append_json_field( EXPORTING iv_name = 'key' iv_value = lv_key CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'context' iv_value = 'remote' CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'path' iv_value = <ls_remote>-path CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'filename' iv_value = <ls_remote>-filename CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'objType' iv_value = ls_item_remote-obj_type CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'objName' iv_value = ls_item_remote-obj_name CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'displayName' iv_value = lv_filename CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'diffAction' iv_value = lv_diff_action CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'diffEventId' iv_value = lv_diff_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'changedBy' iv_value = ls_changed_by-name CHANGING cv_json = lv_row ).
      " Do not embed this SAP event anchor in JavaScript data: WebGUI rewrites it
      " after JSON escaping and corrupts the surrounding script.
      append_json_field( EXPORTING iv_name = 'userAction' iv_value = lv_user_action CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'userEventId' iv_value = lv_user_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transport' iv_value = ls_transport-trkorr CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'lstate' iv_value = <ls_status>-lstate CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'rstate' iv_value = <ls_status>-rstate CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'stateHtml' iv_value = lv_state_html CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transportHtml' iv_value = lv_transport_html CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'transportEventId' iv_value = lv_transport_event_id CHANGING cv_json = lv_row ).
      append_json_field( EXPORTING iv_name = 'defaultMethod' iv_value = zif_abapgit_definitions=>c_method-rm iv_last = abap_true CHANGING cv_json = lv_row ).
      lv_row = lv_row && '}'.
      APPEND lv_row TO lt_rows.
    ENDLOOP.

    ev_json = |[{ concat_lines_of( table = lt_rows sep = ',' ) }]|.
    ev_event_html = li_event_html->render( iv_no_line_breaks = abap_true ).

  ENDMETHOD.


  METHOD render_virtual_list.

    DATA ls_filtered TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA ls_window TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA ls_status LIKE LINE OF it_files-status.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA lv_pattern TYPE string.
    DATA lv_total_count TYPE i.
    DATA lv_offset TYPE i.
    DATA lv_end TYPE i.
    DATA lv_current_page TYPE i.
    DATA lv_total_pages  TYPE i.
    DATA lv_local_count TYPE i.
    DATA lv_from TYPE i.
    DATA lv_to TYPE i.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA lt_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.
    DATA lt_trkorr TYPE zif_abapgit_cts_api=>ty_trkorr_tt.
    DATA lv_json TYPE string.
    DATA lv_event_html TYPE string.
    DATA lt_filter_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA lt_filter_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.
    DATA ls_filter_transport LIKE LINE OF lt_filter_transports.
    DATA ls_filter_changed_by LIKE LINE OF lt_filter_changed_by.
    DATA lo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    FIELD-SYMBOLS <ls_local> LIKE LINE OF it_files-local.
    FIELD-SYMBOLS <ls_remote> LIKE LINE OF it_files-remote.

    " Update the cross-request ms_files cache on every full render (not on filter renders).
    IF iv_filter_value IS INITIAL.
      cache_stage_files( iv_repo_key = ii_repo->get_key( ) is_files = it_files ).
    ENDIF.

    IF iv_filter_value IS INITIAL.
      ls_filtered = it_files.
    ELSE.
      lv_pattern = '*' && to_upper( iv_filter_value ) && '*'.
      lo_dot = ii_repo->get_dot_abapgit( ).

      " Use cached transport/changed-by when valid for this repo to avoid repeated DB round-trips.
      IF gs_filter_cache-valid = abap_true AND gs_filter_cache-repo_key = ii_repo->get_key( ).
        lt_filter_transports = gs_filter_cache-transports.
        lt_filter_changed_by = gs_filter_cache-changed_by.
      ELSE.
        lt_filter_transports = find_transports( ii_repo = ii_repo it_files = it_files ).
        DATA(lt_filter_trkorr_pf) = VALUE zif_abapgit_cts_api=>ty_trkorr_tt(
          FOR ls_t IN lt_filter_transports ( ls_t-trkorr ) ).
        SORT lt_filter_trkorr_pf.
        DELETE ADJACENT DUPLICATES FROM lt_filter_trkorr_pf.
        zcl_abapgit_factory=>get_cts_api( )->prefetch_descriptions( lt_filter_trkorr_pf ).
        lt_filter_changed_by = find_changed_by(
          ii_repo       = ii_repo
          it_files      = it_files
          it_transports = lt_filter_transports ).
        gs_filter_cache-repo_key = ii_repo->get_key( ).
        gs_filter_cache-transports = lt_filter_transports.
        gs_filter_cache-changed_by = lt_filter_changed_by.
        gs_filter_cache-valid = abap_true.
      ENDIF.

      LOOP AT it_files-local ASSIGNING <ls_local>.
        CLEAR: ls_filter_transport, ls_filter_changed_by.
        READ TABLE lt_filter_transports INTO ls_filter_transport
          WITH KEY obj_type = <ls_local>-item-obj_type obj_name = <ls_local>-item-obj_name.
        READ TABLE lt_filter_changed_by INTO ls_filter_changed_by
          WITH TABLE KEY item = <ls_local>-item path = <ls_local>-file-path filename = <ls_local>-file-filename.
        IF sy-subrc <> 0.
          READ TABLE lt_filter_changed_by INTO ls_filter_changed_by
            WITH KEY item = <ls_local>-item.
        ENDIF.
        IF to_upper( <ls_local>-item-obj_type ) CP lv_pattern
            OR to_upper( <ls_local>-item-obj_name ) CP lv_pattern
            OR to_upper( <ls_local>-item-devclass ) CP lv_pattern
            OR to_upper( <ls_local>-file-path ) CP lv_pattern
            OR to_upper( <ls_local>-file-filename ) CP lv_pattern
            OR to_upper( ls_filter_transport-trkorr ) CP lv_pattern
            OR to_upper( ls_filter_changed_by-name ) CP lv_pattern.
          APPEND <ls_local> TO ls_filtered-local.
          READ TABLE it_files-status INTO ls_status
            WITH TABLE KEY path = <ls_local>-file-path filename = <ls_local>-file-filename.
          IF sy-subrc = 0.
            INSERT ls_status INTO TABLE ls_filtered-status.
          ENDIF.
        ENDIF.
      ENDLOOP.

      LOOP AT it_files-remote ASSIGNING <ls_remote>.
        CLEAR: ls_item, ls_filter_transport, ls_filter_changed_by.
        TRY.
            zcl_abapgit_filename_logic=>file_to_object(
              EXPORTING
                iv_filename = <ls_remote>-filename
                iv_path     = <ls_remote>-path
                io_dot      = lo_dot
              IMPORTING
                es_item     = ls_item ).
          CATCH zcx_abapgit_exception ##NO_HANDLER.
        ENDTRY.
        READ TABLE lt_filter_transports INTO ls_filter_transport
          WITH KEY obj_type = ls_item-obj_type obj_name = ls_item-obj_name.
        READ TABLE lt_filter_changed_by INTO ls_filter_changed_by
          WITH TABLE KEY item = ls_item path = <ls_remote>-path filename = <ls_remote>-filename.
        IF sy-subrc <> 0.
          READ TABLE lt_filter_changed_by INTO ls_filter_changed_by
            WITH KEY item = ls_item.
        ENDIF.

        IF to_upper( <ls_remote>-path ) CP lv_pattern
            OR to_upper( <ls_remote>-filename ) CP lv_pattern
            OR to_upper( ls_item-obj_type ) CP lv_pattern
            OR to_upper( ls_item-obj_name ) CP lv_pattern
            OR to_upper( ls_filter_transport-trkorr ) CP lv_pattern
            OR to_upper( ls_filter_changed_by-name ) CP lv_pattern.
          APPEND <ls_remote> TO ls_filtered-remote.
          READ TABLE it_files-status INTO ls_status
            WITH TABLE KEY path = <ls_remote>-path filename = <ls_remote>-filename.
          IF sy-subrc = 0.
            INSERT ls_status INTO TABLE ls_filtered-status.
          ENDIF.
        ENDIF.
      ENDLOOP.
    ENDIF.

    lv_total_count = lines( ls_filtered-local ) + lines( ls_filtered-remote ).
    IF iv_total_count IS NOT INITIAL AND iv_filter_value IS INITIAL.
      lv_total_count = iv_total_count.
    ENDIF.
    lv_offset = nmax( val1 = 0 val2 = iv_offset ).
    lv_end = nmin( val1 = lv_offset + iv_window_size val2 = lv_total_count ).

    " Page number (1-based) and total pages for the navigation display
    IF iv_window_size > 0.
      lv_current_page = lv_offset DIV iv_window_size + 1.
      lv_total_pages  = ( lv_total_count + iv_window_size - 1 ) DIV iv_window_size.
    ELSE.
      lv_current_page = 1.
      lv_total_pages  = 1.
    ENDIF.
    IF lv_total_pages < 1.
      lv_total_pages = 1.
    ENDIF.

    lv_local_count = lines( ls_filtered-local ).

    IF lv_offset < lv_local_count.
      lv_from = lv_offset + 1.
      lv_to = nmin( val1 = lv_end val2 = lv_local_count ).
      LOOP AT ls_filtered-local ASSIGNING <ls_local> FROM lv_from TO lv_to.
        APPEND <ls_local> TO ls_window-local.
        READ TABLE ls_filtered-status INTO ls_status
          WITH TABLE KEY path = <ls_local>-file-path filename = <ls_local>-file-filename.
        IF sy-subrc = 0.
          INSERT ls_status INTO TABLE ls_window-status.
        ENDIF.
      ENDLOOP.
    ENDIF.

    IF lv_end > lv_local_count.
      lv_from = nmax( val1 = 1 val2 = lv_offset - lv_local_count + 1 ).
      lv_to = lv_end - lv_local_count.
      LOOP AT ls_filtered-remote ASSIGNING <ls_remote> FROM lv_from TO lv_to.
        APPEND <ls_remote> TO ls_window-remote.
        READ TABLE ls_filtered-status INTO ls_status
          WITH TABLE KEY path = <ls_remote>-path filename = <ls_remote>-filename.
        IF sy-subrc = 0.
          INSERT ls_status INTO TABLE ls_window-status.
        ENDIF.
      ENDLOOP.
    ENDIF.

    IF iv_filter_value IS NOT INITIAL.
      " Reuse pre-pass data; transport descriptions were already prefetched above.
      lt_transports = lt_filter_transports.
      lt_changed_by = lt_filter_changed_by.
    ELSE.
      lt_transports = find_transports( ii_repo = ii_repo it_files = ls_window ).
      lt_trkorr = VALUE zif_abapgit_cts_api=>ty_trkorr_tt(
        FOR ls_transport IN lt_transports ( ls_transport-trkorr ) ).
      SORT lt_trkorr.
      DELETE ADJACENT DUPLICATES FROM lt_trkorr.
      zcl_abapgit_factory=>get_cts_api( )->prefetch_descriptions( lt_trkorr ).

      lt_changed_by = find_changed_by(
        ii_repo       = ii_repo
        it_files      = ls_window
        it_transports = lt_transports ).
    ENDIF.

    render_stage_data_json(
      EXPORTING ii_repo = ii_repo it_files = ls_window it_transports = lt_transports it_changed_by = lt_changed_by
      IMPORTING ev_json = lv_json ev_event_html = lv_event_html ).

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.
    ri_html->add( '<div id="stageVirtualPager" class="stage-virtual-pager margin-v5" style="display:flex;justify-content:space-between;align-items:center;">' ).
    ri_html->add( '<span id="stageVirtualInfo" class="pad-sides"></span>' ).
    ri_html->add( '<span class="stage-virtual-nav">' ).

    " ── First ───────────────────────────────────────────────────────────
    IF lv_offset > 0 AND iv_first_action IS NOT INITIAL.
      ri_html->add( |<a id="stageVirtualFirst" href="sapevent:{ iv_first_action }">First</a>| ).
    ELSE.
      ri_html->add( '<span id="stageVirtualFirst" class="grey">First</span>' ).
    ENDIF.
    ri_html->add( '&nbsp;&nbsp;' ).

    " ── Previous ────────────────────────────────────────────────────────
    IF lv_offset > 0 AND iv_prev_action IS NOT INITIAL.
      ri_html->add( |<a id="stageVirtualPrev" href="sapevent:{ iv_prev_action }">Prev</a>| ).
    ELSE.
      ri_html->add( '<span id="stageVirtualPrev" class="grey">Prev</span>' ).
    ENDIF.
    ri_html->add( '&nbsp;&nbsp;' ).

    " ── Page indicator (clickable when jump action available) ────────────
    ri_html->add( |<span id="stageVirtualPageNum" style="padding:0 6px;font-weight:bold;">{ lv_current_page }&nbsp;/&nbsp;{ lv_total_pages }</span>| ).
    ri_html->add( '&nbsp;&nbsp;' ).

    " ── Next ────────────────────────────────────────────────────────────
    IF lv_end < lv_total_count AND iv_next_action IS NOT INITIAL.
      ri_html->add( |<a id="stageVirtualNext" href="sapevent:{ iv_next_action }">Next</a>| ).
    ELSE.
      ri_html->add( '<span id="stageVirtualNext" class="grey">Next</span>' ).
    ENDIF.
    ri_html->add( '&nbsp;&nbsp;' ).

    " ── Last ────────────────────────────────────────────────────────────
    IF lv_end < lv_total_count AND iv_last_action IS NOT INITIAL.
      ri_html->add( |<a id="stageVirtualLast" href="sapevent:{ iv_last_action }">Last</a>| ).
    ELSE.
      ri_html->add( '<span id="stageVirtualLast" class="grey">Last</span>' ).
    ENDIF.

    ri_html->add( '</span>' ).
    ri_html->add( '</div>' ).
    ri_html->add( '<table id="stageTab" class="stage_tab w100">' ).
    ri_html->add( '<thead><tr class="local">' ).
    ri_html->add( '<th class="stage-status"></th>' ).
    ri_html->add( '<th class="stage-objtype">Type</th>' ).
    ri_html->add( '<th title="Click filename to see diff">File</th>' ).
    ri_html->add( '<th style="width:9em">Changed by (<a href="#" id="stageFilterByMe" class="command" title="Filter changed by ">me</a>)</th>' ).
    ri_html->add( '<th style="width:9em">Transport</th>' ).
    ri_html->add( '<th style="width:3em"></th>' ).
    ri_html->add( '<th class="cmd" style="width:12em">Command</th>' ).
    ri_html->add( '</tr></thead>' ).
    ri_html->add( '<tbody id="stageVirtualBody"><tr><td colspan="7">Loading stage data...</td></tr></tbody>' ).
    ri_html->add( '</table>' ).
    " Keep JavaScript-triggered SAP events as real HTML for WebGUI transformation.
    " Do not construct SAP event URIs at runtime; Edge cannot launch that private scheme.
    ri_html->add( |<div id="stageVirtualEventBridges" style="display:none">{ lv_event_html }</div>| ).
    ri_html->add( '<form id="stageVirtualFilterForm" method="post" action="sapevent:stage_virtual_filter" style="display:none">' ).
    ri_html->add( '<input id="stageVirtualFilterValue" type="hidden" name="filterValue" value="">' ).
    ri_html->add( '</form>' ).
    IF iv_jump_action IS NOT INITIAL.
      ri_html->add( |<form id="stageVirtualJumpForm" method="post" action="sapevent:{ iv_jump_action }" style="display:none">| ).
      ri_html->add( '<input id="stageVirtualJumpOffset" type="hidden" name="pageOffset" value="0">' ).
      ri_html->add( '<input id="stageVirtualJumpQuery" type="hidden" name="pageQuery" value="">' ).
      ri_html->add( '</form>' ).
    ENDIF.
    ri_html->add( '<script>' ).
    ri_html->add( |window.OrtecStageRows = { lv_json };| ).
    ri_html->add( 'window.OrtecStagePage = {' ).
    ri_html->add( |  offset: { lv_offset },| ).
    ri_html->add( |  end: { lv_end },| ).
    ri_html->add( |  total: { lv_total_count },| ).
    ri_html->add( |  windowSize: { iv_window_size },| ).
    ri_html->add( |  currentPage: { lv_current_page },| ).
    ri_html->add( |  totalPages: { lv_total_pages },| ).
    ri_html->add( |  jumpAction: "{ iv_jump_action }"| ).
    ri_html->add( '};' ).
    ri_html->add( 'window.OrtecStageMethods = {' ).
    ri_html->add( |  add: "{ zif_abapgit_definitions=>c_method-add }",| ).
    ri_html->add( |  remove: "{ zif_abapgit_definitions=>c_method-rm }",| ).
    ri_html->add( |  ignore: "{ zif_abapgit_definitions=>c_method-ignore }",| ).
    ri_html->add( |  skip: "{ zif_abapgit_definitions=>c_method-skip }"| ).
    ri_html->add( '};' ).
    ri_html->add( '</script>' ).

  ENDMETHOD.


  METHOD render_virtual_adapter_script.

    CREATE OBJECT ri_html TYPE zcl_abapgit_html.
    ri_html->set_title( 'ZCL_ABAPGIT_ORTEC_GIT_STAGE virtual adapter' ).

    ri_html->add( 'if (window.gStageParams && gStageParams.virtualActive && window.OrtecStageRows) {' ).
    ri_html->add( '  window.OrtecStageVirtualReady = true;' ).
    ri_html->add( '  (function(){' ).
    ri_html->add( '  try {' ).
    ri_html->add( '    var rows = window.OrtecStageRows || [];' ).
    ri_html->add( '    var pageMeta = window.OrtecStagePage || { offset: 0, end: rows.length, total: rows.length };' ).
    ri_html->add( '    var filtered = rows.slice(0);' ).
    ri_html->add( '    var methods = window.OrtecStageMethods || {};' ).
    ri_html->add( '    var pageSize = gStageParams.virtualWindowSize || 150;' ).
    ri_html->add( '    var page = 0, filterTimer = null, store = "ortec.stage." + (gStageParams.seed || "default");' ).
    ri_html->add( '    function load(){try{return JSON.parse(sessionStorage.getItem(store)||"{}")}catch(e){return {}}}' ).
    ri_html->add( '    var state = load();' ).
    ri_html->add( '    function save(){try{sessionStorage.setItem(store,JSON.stringify(state))}catch(e){}}' ).
    ri_html->add( '    function id(name) { return document.getElementById(name); }' ).
    ri_html->add( '    function addCell(row, value) { var cell = document.createElement("td"); cell.appendChild(document.createTextNode(value || "")); row.appendChild(cell); return cell; }' ).
    ri_html->add( '    function addAction(cell, text, method) { var link = document.createElement("a"); link.href = "#"; link.setAttribute("data-method", method); link.appendChild(document.createTextNode(text)); cell.appendChild(link); }' ).
    " Click the WebGUI-transformed real anchor; never launch the private URI from JavaScript.
    ri_html->add( '    function submitEvent(eventId) { var link = id(eventId); if (!link) { return false; } if (typeof link.click === "function") { link.click(); } else if (link.onclick) { link.onclick(); } return false; }' ).
    ri_html->add( '    function selectedCount() { var n = 0, key; for (key in state) { if (state.hasOwnProperty(key)) { n++; } } return n; }' ).
    " The patch page lists only the objects marked "add": count those for the Patch label
    ri_html->add( '    function addCount() { var n = 0, key; for (key in state) { if (state.hasOwnProperty(key) && state[key] === methods.add) { n++; } } return n; }' ).
    ri_html->add( '    var patchAllLabel = null;' ).
    ri_html->add( '    function methodText(method) { if (method === methods.add) { return "add"; } if (method === methods.remove) { return "remove"; } if (method === methods.ignore) { return "ignore"; } return method || ""; }' ).
    ri_html->add( '    function rowText(row) { return [row.objType, row.objName, row.displayName, row.changedBy, row.transport].join(" ").toUpperCase(); }' ).
    ri_html->add( '    function submitVirtualFilter() {' ).
    ri_html->add( '      var input = id(gStageParams.ids.objectSearch);' ).
    ri_html->add( '      var form = id("stageVirtualFilterForm"), field = id("stageVirtualFilterValue");' ).
    ri_html->add( '      if (!form || !field) { return; }' ).
    ri_html->add( '      field.value = input ? input.value : "";' ).
    ri_html->add( '      if (input) { try { sessionStorage.setItem("ortec.stage.refocusPos", input.selectionStart != null ? input.selectionStart : input.value.length); } catch(e) {} }' ).
    ri_html->add( '      if (input) { input.style.opacity = "1"; }' ).
    ri_html->add( '      form.submit();' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function getDebounceMs() {' ).
    ri_html->add( '      var t = pageMeta.total || rows.length;' ).
    ri_html->add( '      if (t < 500) { return 300; } if (t < 2000) { return 600; } if (t < 5000) { return 1000; } return 1500;' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function applyFilter() {' ).
    ri_html->add( '      var val = filterInput ? filterInput.value : "";' ).
    ri_html->add( '      if (!val) { if (filterTimer) { clearTimeout(filterTimer); } submitVirtualFilter(); return; }' ).
    ri_html->add( '      if (pageMeta.total > 2000 && val.length < 3) { return; }' ).
    ri_html->add( '      if (filterInput) { filterInput.style.opacity = "0.6"; }' ).
    ri_html->add( '      if (filterTimer) { clearTimeout(filterTimer); }' ).
    ri_html->add( '      filterTimer = setTimeout(submitVirtualFilter, getDebounceMs());' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function updateButtons() {' ).
    ri_html->add( '      var n = selectedCount();' ).
    ri_html->add( '      var selectedButton = id(gStageParams.ids.commitSelectedBtn);' ).
    ri_html->add( '      var filteredButton = id(gStageParams.ids.commitFilteredBtn);' ).
    ri_html->add( '      var allButton = id(gStageParams.ids.commitAllBtn);' ).
    ri_html->add( '      var patchButton = id(gStageParams.ids.patchBtn), m = addCount();' ).
    ri_html->add( '      if (patchButton) {' ).
    ri_html->add( '        if (patchAllLabel === null) { patchAllLabel = patchButton.innerHTML; }' ).
    ri_html->add( '        patchButton.innerHTML = m > 0 ? "Patch <b>Selected</b> (" + m + ")" : patchAllLabel;' ).
    ri_html->add( '      }' ).
    ri_html->add( '      if (n > 0) {' ).
    ri_html->add( '        /* Items selected: show Commit Selected only */' ).
    ri_html->add( '        if (selectedButton) { selectedButton.style.display = ""; }' ).
    ri_html->add( '        if (selectedButton && selectedButton.querySelector(".counter")) { selectedButton.querySelector(".counter").innerHTML = n; }' ).
    ri_html->add( '        if (filteredButton) { filteredButton.style.display = "none"; }' ).
    ri_html->add( '        if (allButton) { allButton.style.display = "none"; }' ).
    ri_html->add( '      } else {' ).
    ri_html->add( '        /* Nothing selected: show Add Filtered and Add All, hide Commit Selected */' ).
    ri_html->add( '        if (selectedButton) { selectedButton.style.display = "none"; }' ).
    ri_html->add( '        if (filteredButton) { filteredButton.style.display = filtered.length ? "" : "none"; }' ).
    ri_html->add( '        if (filteredButton && filteredButton.querySelector(".counter")) { filteredButton.querySelector(".counter").innerHTML = filtered.length; }' ).
    ri_html->add( '        if (allButton) { allButton.style.display = ""; }' ).
    ri_html->add( '      }' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function addSectionHeader(body, context) {' ).
    ri_html->add( '      var row = document.createElement("tr"); row.className = context;' ).
    ri_html->add( '      function th(cls, span) { var t = document.createElement("th"); if (cls) { t.className = cls; } if (span) { t.colSpan = span; } return t; }' ).
    ri_html->add( '      if (context === "local") {' ).
    ri_html->add( '        row.appendChild(th("stage-status")); row.appendChild(th("stage-objtype"));' ).
    ri_html->add( '        var fileCell = th(); fileCell.appendChild(document.createTextNode("Local changes")); row.appendChild(fileCell);' ).
    ri_html->add( '        row.appendChild(th()); row.appendChild(th()); row.appendChild(th());' ).
    ri_html->add( '        var cmdCell = th("cmd"); cmdCell.setAttribute("data-bulk-context", context);' ).
    ri_html->add( '        addAction(cmdCell, "add\u2193", methods.add); cmdCell.appendChild(document.createTextNode(" "));' ).
    ri_html->add( '        addAction(cmdCell, "reset\u2193", ""); row.appendChild(cmdCell);' ).
    ri_html->add( '      } else {' ).
    ri_html->add( '        row.appendChild(th()); row.appendChild(th());' ).
    ri_html->add( '        var fileCell = th(null, 3); fileCell.appendChild(document.createTextNode("Files to remove or non-code")); row.appendChild(fileCell);' ).
    ri_html->add( '        row.appendChild(th());' ).
    ri_html->add( '        var cmdCell = th("cmd"); cmdCell.setAttribute("data-bulk-context", context);' ).
    ri_html->add( '        addAction(cmdCell, "ignore\u2193", methods.ignore); cmdCell.appendChild(document.createTextNode(" "));' ).
    ri_html->add( '        addAction(cmdCell, "remove\u2193", methods.remove); cmdCell.appendChild(document.createTextNode(" "));' ).
    ri_html->add( '        addAction(cmdCell, "reset\u2193", ""); row.appendChild(cmdCell);' ).
    ri_html->add( '      }' ).
    ri_html->add( '      body.appendChild(row);' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function paintRowSelection(row, data) {' ).
    ri_html->add( '      if (!row || !data) { return; }' ).
    ri_html->add( '      var selected = state[data.key] || "";' ).
    ri_html->add( '      var status = row.querySelector("td.status");' ).
    ri_html->add( '      var cmd = row.querySelector("td.cmd");' ).
    ri_html->add( '      if (!status || !cmd) { return; }' ).
    ri_html->add( '      status.innerHTML = ""; cmd.innerHTML = "";' ).
    ri_html->add( '      if (selected) { status.innerHTML = "<span style=\"background-color:#ddd;color:#000;font-weight:bold;padding:1px 4px\">" + selected + "</span>"; }' ).
    ri_html->add( '      else { status.appendChild(document.createTextNode("?")); }' ).
    ri_html->add( '      if (selected) { addAction(cmd, "reset", ""); }' ).
    ri_html->add( '      else if (data.context === "local") { addAction(cmd, "add", methods.add); }' ).
    ri_html->add( '      else { addAction(cmd, "ignore", methods.ignore); cmd.appendChild(document.createTextNode(" ")); addAction(cmd, "remove", methods.remove); }' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function findFilteredByKey(key) {' ).
    ri_html->add( '      for (var i = 0; i < filtered.length; i++) { if (filtered[i].key === key) { return filtered[i]; } }' ).
    ri_html->add( '      return null;' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function render() {' ).
    ri_html->add( '      var body = id("stageVirtualBody"); if (!body) { return; }' ).
    ri_html->add( '      while (body.firstChild) { body.removeChild(body.firstChild); }' ).
    ri_html->add( '      var start = page * pageSize; var end = Math.min(start + pageSize, filtered.length);' ).
    ri_html->add( '      var lastContext = "";' ).
    ri_html->add( '      for (var i = start; i < end; i++) {' ).
    ri_html->add( '        var data = filtered[i]; var row = document.createElement("tr"); row.className = data.context; row.setAttribute("data-key", data.key);' ).
    ri_html->add( '        if (data.context !== lastContext) { addSectionHeader(body, data.context); lastContext = data.context; }' ).
    ri_html->add( '        var stateCell = document.createElement("td"); stateCell.innerHTML = data.stateHtml || ""; row.appendChild(stateCell);' ).
    ri_html->add( '        var typeCell = document.createElement("td"); typeCell.className = "type"; typeCell.appendChild(document.createTextNode(data.objType || "")); row.appendChild(typeCell);' ).
    ri_html->add( '        var nameCell = document.createElement("td"); nameCell.className = "name";' ).
    ri_html->add( '        if (data.context === "local" && data.diffAction) {' ).
    ri_html->add( '          var nLink = document.createElement("a"); nLink.href = "#";' ).
    " Capture the bridge ID per row; direct loop-variable capture would target the last row.
    ri_html->add( '          (function(link, eventId) { link.onclick = function(e) { if (e && e.preventDefault) { e.preventDefault(); } return submitEvent(eventId); }; })(nLink, data.diffEventId);' ).
    ri_html->add( '          nLink.appendChild(document.createTextNode(data.displayName || "")); nameCell.appendChild(nLink);' ).
    ri_html->add( '        } else { nameCell.appendChild(document.createTextNode(data.displayName || "")); }' ).
    ri_html->add( '        row.appendChild(nameCell);' ).
    ri_html->add( '        var userCell = document.createElement("td"); userCell.className = "user"; userCell.style.whiteSpace = "nowrap";' ).
    " Keep this value as text in the virtual UI; embedding its SAP event anchor
    " lets WebGUI modify the surrounding JavaScript after serialization.
    ri_html->add( '        userCell.textContent = data.changedBy || "";' ).
    ri_html->add( '        if (data.userEventId) { userCell.style.cursor = "pointer";' ).
    ri_html->add( '          (function(cell, eventId) { cell.onclick = function(e) {' ).
    ri_html->add( '            e = e || window.event; if (e.stopPropagation) { e.stopPropagation(); }' ).
    ri_html->add( '            e.cancelBubble = true; return submitEvent(eventId);' ).
    ri_html->add( '          }; })(userCell, data.userEventId); }' ).
    ri_html->add( '        row.appendChild(userCell);' ).
    "ri_html->add( '        var transportCell = document.createElement("td"); transportCell.className = "transport"; transportCell.style.whiteSpace = "nowrap"; transportCell.innerHTML = data.transportHtml || data.transport || ""; row.appendChild(transpor
    "tCell);' ).
    ri_html->add( '        var transportCell = document.createElement("td");'
               && ' transportCell.className = "transport";'
               && ' transportCell.style.whiteSpace = "nowrap";'
               && ' transportCell.innerHTML = data.transportHtml || data.transport || "";'
               && ' row.appendChild(transportCell);' ).
    " Keep the transport jump target in real HTML, not serialized JavaScript.
    ri_html->add( '        if (data.transportEventId) { transportCell.style.cursor = "pointer";' ).
    ri_html->add( '          (function(cell, eventId) { cell.onclick = function(e) {' ).
    ri_html->add( '            e = e || window.event; if (e.stopPropagation) { e.stopPropagation(); }' ).
    ri_html->add( '            e.cancelBubble = true; return submitEvent(eventId);' ).
    ri_html->add( '          }; })(transportCell, data.transportEventId); }' ).
    ri_html->add( '        var status = document.createElement("td"); status.className = "status"; row.appendChild(status);' ).
    ri_html->add( '        var cmd = document.createElement("td"); cmd.className = "cmd"; row.appendChild(cmd);' ).
    ri_html->add( '        paintRowSelection(row, data);' ).
    ri_html->add( '        body.appendChild(row);' ).
    ri_html->add( '      }' ).
    ri_html->add( '      if (!filtered.length) { var empty = document.createElement("tr"); var emptyCell = addCell(empty, "No files match the current filter"); emptyCell.colSpan = 7; body.appendChild(empty); }' ).
    ri_html->add( '      var info = id("stageVirtualInfo"); if (info) { info.innerHTML = "Showing " + (filtered.length ? pageMeta.offset + start + 1 : 0) + "-" + (pageMeta.offset + end) + " of " + pageMeta.total + " files"; }' ).
    ri_html->add( '      var prevButton = id("stageVirtualPrev"); if (prevButton) { prevButton.disabled = page <= 0; }' ).
    ri_html->add( '      var nextButton = id("stageVirtualNext"); if (nextButton) { nextButton.disabled = end >= filtered.length; }' ).
    ri_html->add( '      updateButtons();' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function submit(action) {' ).
    " Submit through the page-global, server-rendered sapevent form (submitSapeventForm
    " in the common JS); a form built or re-targeted in JS is not wired up by WebGUI.
    ri_html->add( '      var params = {}, n = 0, key;' ).
    ri_html->add( '      for (key in state) { if (state.hasOwnProperty(key)) { params[key] = state[key]; n++; } }' ).
    " No selection on Patch: the server patches the default commit set (see GET_PAGE_PATCH)
    ri_html->add( '      if (!n && action !== gStageParams.patchAction) {' ).
    ri_html->add( '        alert("No files selected. Mark at least one file with Add, Remove, or Ignore first.");' ).
    ri_html->add( '        return;' ).
    ri_html->add( '      }' ).
    ri_html->add( '      submitSapeventForm(params, action, "post");' ).
    ri_html->add( '    }' ).
    ri_html->add( '    function markFilteredAndSubmit() {' ).
    ri_html->add( '      for (var i = 0; i < filtered.length; i++) { state[filtered[i].key] = filtered[i].defaultMethod; }' ).
    ri_html->add( '      save(); submit(gStageParams.formAction);' ).
    ri_html->add( '    }' ).
    ri_html->add( '    /* Previous/Next are server-side links; do not override them here. */' ).
    ri_html->add( '    var body = id("stageVirtualBody");' ).
    ri_html->add( '    if (body) { body.onclick = function(event) {' ).
    ri_html->add( '      event = event || window.event; var target = event.target || event.srcElement;' ).
    ri_html->add( '      var bulkContext = target && target.parentNode && target.parentNode.getAttribute ? target.parentNode.getAttribute("data-bulk-context") : "";' ).
    ri_html->add( '      if (bulkContext && target.getAttribute && target.getAttribute("data-method") !== null) {' ).
    ri_html->add( '        if (event.preventDefault) { event.preventDefault(); } event.cancelBubble = true;' ).
    ri_html->add( '        var bulkMethod = target.getAttribute("data-method");' ).
    ri_html->add( '        for (var bi = 0; bi < filtered.length; bi++) { if (filtered[bi].context === bulkContext) { if (bulkMethod) { state[filtered[bi].key] = bulkMethod; } else { delete state[filtered[bi].key]; } } }' ).
    ri_html->add( '        save(); render(); return false;' ).
    ri_html->add( '      }' ).
    ri_html->add( '      if (target && target.getAttribute && target.getAttribute("data-method") !== null) {' ).
    ri_html->add( '        if (event.preventDefault) { event.preventDefault(); } event.cancelBubble = true;' ).
    ri_html->add( '        var row = target; while (row && row.tagName !== "TR") { row = row.parentNode; }' ).
    ri_html->add( '        if (row) {' ).
    ri_html->add( '          var key = row.getAttribute("data-key");' ).
    ri_html->add( '          var method = target.getAttribute("data-method");' ).
    ri_html->add( '          if (method) { state[key] = method; } else { delete state[key]; }' ).
    ri_html->add( '          save();' ).
    ri_html->add( '          paintRowSelection(row, findFilteredByKey(key));' ).
    ri_html->add( '          updateButtons();' ).
    ri_html->add( '        }' ).
    ri_html->add( '        return false;' ).
    ri_html->add( '      }' ).
    ri_html->add( '    }; }' ).
    ri_html->add( '    var filterInput = id(gStageParams.ids.objectSearch);' ).
    ri_html->add( '    if (filterInput) { filterInput.oninput = applyFilter; filterInput.onkeyup = applyFilter;' ).
    ri_html->add( '      filterInput.onkeydown = function(e) { if ((e.keyCode || e.which) === 13) { if (filterTimer) { clearTimeout(filterTimer); } submitVirtualFilter(); } };' ).
    ri_html->add( '    }' ).
    ri_html->add( '    var meBtn = id("stageFilterByMe");' ).
    ri_html->add( '    if (meBtn) { meBtn.onclick = function(evt) {' ).
    ri_html->add( '      if (evt && evt.preventDefault) { evt.preventDefault(); }' ).
    ri_html->add( '      var srch = id(gStageParams.ids.objectSearch);' ).
    ri_html->add( '      if (srch) {' ).
    " Toggle like the standard "me" link: a second click clears the filter again
    ri_html->add( '        var me = gStageParams.user || "";' ).
    ri_html->add( '        srch.value = (srch.value.toUpperCase() === me.toUpperCase()) ? "" : me;' ).
    ri_html->add( '        if (srch.focus) { srch.focus(); }' ).
    ri_html->add( '        if (srch.select) { srch.select(); }' ).
    ri_html->add( '        applyFilter();' ).
    ri_html->add( '      }' ).
    ri_html->add( '      return false;' ).
    ri_html->add( '    }; }' ).
    ri_html->add( '    var commitSelected = id(gStageParams.ids.commitSelectedBtn); if (commitSelected) { commitSelected.onclick = function(){ submit(gStageParams.formAction); return false; }; }' ).
    ri_html->add( '    var commitFiltered = id(gStageParams.ids.commitFilteredBtn); if (commitFiltered) { commitFiltered.onclick = function(){ markFilteredAndSubmit(); return false; }; }' ).
    ri_html->add( '    var patchButton = id(gStageParams.ids.patchBtn); if (patchButton) { patchButton.onclick = function(){ submit(gStageParams.patchAction); return false; }; }' ).
    ri_html->add( '    window.submitPatch = function(){ submit(gStageParams.patchAction); return false; };' ).
    " Hotkeys of the stage page call these when StageHelper is not active
    ri_html->add( '    window.submitCommit = function(){ if (selectedCount() > 0) { submit(gStageParams.formAction); } else { submitEvent(gStageParams.ids.commitAllBtn); } return false; };' ).
    ri_html->add( '    window.onFilterMe = function(){ var me = id("stageFilterByMe"); if (me && me.onclick) { me.onclick(); } return false; };' ).
    ri_html->add( '    // Page-number click: prompt for page number or name/pattern and POST to jump action' ).
    ri_html->add( '    var pageNum = id("stageVirtualPageNum");' ).
    ri_html->add( '    if (pageNum && pageMeta.jumpAction) {' ).
    ri_html->add( '      pageNum.style.cursor = "pointer";' ).
    ri_html->add( '      pageNum.title = "Click to jump to page or search by name";' ).
    ri_html->add( '      pageNum.style.textDecoration = "underline dotted";' ).
    ri_html->add( '      pageNum.onclick = function() {' ).
    ri_html->add( '        var total = pageMeta.totalPages || 1;' ).
    ri_html->add( '        var cur = pageMeta.currentPage || 1;' ).
    ri_html->add( '        var input = prompt("Jump to page (1\u2013" + total + ") or search (e.g. Name*):", cur);' ).
    ri_html->add( '        if (input === null) { return; }' ).
    ri_html->add( '        input = input.trim();' ).
    ri_html->add( '        if (!input) { return; }' ).
    ri_html->add( '        var offset = 0;' ).
    ri_html->add( '        var query = "";' ).
    ri_html->add( '        if (!isNaN(input)) {' ).
    ri_html->add( '          var t = Math.min(Math.max(1, parseInt(input, 10)), total);' ).
    ri_html->add( '          offset = (t - 1) * (pageMeta.windowSize || 150);' ).
    ri_html->add( '        } else {' ).
    ri_html->add( '          query = input;' ).
    ri_html->add( '        }' ).
    ri_html->add( '        var form = id("stageVirtualJumpForm"), fOffset = id("stageVirtualJumpOffset"), fQuery = id("stageVirtualJumpQuery");' ).
    ri_html->add( '        if (!form || !fOffset || !fQuery) { return; } fOffset.value = offset; fQuery.value = query; form.submit();' ).
    ri_html->add( '      };' ).
    ri_html->add( '    }' ).
    ri_html->add( '    render();' ).
    ri_html->add( '    try {' ).
    ri_html->add( '      var rp = sessionStorage.getItem("ortec.stage.refocusPos");' ).
    ri_html->add( '      if (rp !== null) {' ).
    ri_html->add( '        sessionStorage.removeItem("ortec.stage.refocusPos");' ).
    ri_html->add( '        var rf = id(gStageParams.ids.objectSearch);' ).
    ri_html->add( '        if (rf) { rf.focus(); var pp = parseInt(rp, 10); if (!isNaN(pp)) { rf.setSelectionRange(pp, pp); } }' ).
    ri_html->add( '      }' ).
    ri_html->add( '    } catch(e2) {}' ).
    ri_html->add( '  } catch (e) {' ).
    ri_html->add( '    var body = document.getElementById("stageVirtualBody");' ).
    ri_html->add( '    if (body) { body.innerHTML = "<tr><td colspan=\"7\" class=\"error\">Virtual stage initialization failed: " + (e && e.message ? e.message : e) + "</td></tr>"; }' ).
    ri_html->add( '  }' ).
    ri_html->add( '  }());' ).
    ri_html->add( '}' ).

  ENDMETHOD.


  METHOD has_stage_cache.

    IF gs_stage_cache_meta-valid <> abap_true.
      RETURN.
    ENDIF.
    IF gs_stage_cache_meta-repo_key <> iv_repo_key.
      RETURN.
    ENDIF.
    rv_valid = abap_true.

  ENDMETHOD.


  METHOD cache_stage_files.

    DATA lv_file_count TYPE i.

    lv_file_count = lines( is_files-local ) + lines( is_files-remote ).
    IF lv_file_count > c_stage_cache_max_files.
      RETURN. " Too large — skip to avoid out-of-memory risk.
    ENDIF.

    EXPORT stage_files = is_files TO MEMORY ID 'ORTEC_STAGE_FILES'.
    gs_stage_cache_meta-repo_key = iv_repo_key.
    gs_stage_cache_meta-valid    = abap_true.

  ENDMETHOD.


  METHOD restore_stage_files.

    IMPORT stage_files = rs_files FROM MEMORY ID 'ORTEC_STAGE_FILES'.

  ENDMETHOD.

  METHOD reset_caches.

    " The caches are only valid for the file set they were built from: drop them
    " whenever the stage page (re)loads its files (open, refresh, branch switch)
    CLEAR: gs_filter_cache, gs_stage_cache_meta.
    FREE MEMORY ID 'ORTEC_STAGE_FILES'.

  ENDMETHOD.
ENDCLASS.
