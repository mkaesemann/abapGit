"! Scope of an Agent API request (docs/ortec/agent-api, section 7): the object filter for the stage logic and the
"! post-filter for its results. Never hands out an empty filter, because an empty filter makes abapGit serialize the
"! whole repository. A scope that resolves to nothing is empty (is_empty) and must not reach abapGit.
CLASS zcl_abapgit_ortec_mcp_scope DEFINITION
  PUBLIC
  FINAL
  CREATE PRIVATE.

  PUBLIC SECTION.

    TYPES ty_trkorrs TYPE STANDARD TABLE OF trkorr WITH DEFAULT KEY.
    TYPES:
      BEGIN OF ty_object_key,
        obj_type TYPE tadir-object,
        obj_name TYPE tadir-obj_name,
      END OF ty_object_key,
      ty_object_keys TYPE HASHED TABLE OF ty_object_key WITH UNIQUE KEY obj_type obj_name.
    TYPES:
      BEGIN OF ty_file_key,
        path     TYPE string,
        filename TYPE string,
      END OF ty_file_key,
      ty_file_keys TYPE HASHED TABLE OF ty_file_key WITH UNIQUE KEY path filename.

    "! @parameter is_scope | scope of the request
    "! @parameter iv_package | root package of the repository
    "! @parameter io_dot | .abapgit.xml of the repository (needed for the files scope)
    CLASS-METHODS create
      IMPORTING
        !is_scope       TYPE zif_abapgit_ortec_mcp=>ty_scope
        !iv_package     TYPE devclass
        !io_dot         TYPE REF TO zcl_abapgit_dot_abapgit OPTIONAL
      RETURNING
        VALUE(ro_scope) TYPE REF TO zcl_abapgit_ortec_mcp_scope
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    "! Upper-case and validate transport numbers (400 invalid_transport); duplicates removed
    CLASS-METHODS normalize_transports
      IMPORTING
        !it_transports    TYPE string_table
      RETURNING
        VALUE(rt_trkorrs) TYPE ty_trkorrs
      RAISING
        zcx_abapgit_ortec_mcp.
    "! A request with all its tasks, a task alone (404 transport_not_found for unknown numbers)
    CLASS-METHODS expand_transports
      IMPORTING
        !it_trkorrs       TYPE ty_trkorrs
      RETURNING
        VALUE(rt_trkorrs) TYPE ty_trkorrs
      RAISING
        zcx_abapgit_ortec_mcp.
    "! The user's tasks in modifiable requests and the user's own modifiable requests
    CLASS-METHODS mine_transports
      IMPORTING
        !iv_user          TYPE syuname
      RETURNING
        VALUE(rt_trkorrs) TYPE ty_trkorrs.
    "! Path with leading and trailing slash
    CLASS-METHODS normalize_path
      IMPORTING
        !iv_path       TYPE string
      RETURNING
        VALUE(rv_path) TYPE string.

    METHODS get_type
      RETURNING
        VALUE(rv_type) TYPE string.
    "! Scope "all": no filter, no post-filter
    METHODS is_full
      RETURNING
        VALUE(rv_full) TYPE abap_bool.
    "! Nothing to look at: return an empty result without calling abapGit
    METHODS is_empty
      RETURNING
        VALUE(rv_empty) TYPE abap_bool.
    "! Object filter for the stage logic; not bound for "all" and when no object is in scope
    METHODS get_filter
      RETURNING
        VALUE(ri_filter) TYPE REF TO zif_abapgit_object_filter.
    METHODS get_objects
      RETURNING
        VALUE(rt_objects) TYPE ty_object_keys.
    "! Requested files without an object (files scope only), e.g. /.abapgit.xml
    METHODS get_root_files
      RETURNING
        VALUE(rt_files) TYPE ty_file_keys.
    "! Expanded transports (transport and mine scopes)
    METHODS get_trkorrs
      RETURNING
        VALUE(rt_trkorrs) TYPE ty_trkorrs.
    "! Post-filter for a status row
    METHODS contains
      IMPORTING
        !iv_obj_type       TYPE clike
        !iv_obj_name       TYPE clike
        !iv_path           TYPE string
        !iv_filename       TYPE string
      RETURNING
        VALUE(rv_contains) TYPE abap_bool.

  PROTECTED SECTION.
  PRIVATE SECTION.

    DATA mv_type TYPE string.
    DATA mv_full TYPE abap_bool.
    DATA mi_filter TYPE REF TO zif_abapgit_object_filter.
    DATA mt_objects TYPE ty_object_keys.
    DATA mt_files TYPE ty_file_keys.
    DATA mt_root_files TYPE ty_file_keys.
    DATA mt_trkorrs TYPE ty_trkorrs.

    METHODS init_transports
      IMPORTING
        !it_trkorrs TYPE ty_trkorrs
        !iv_package TYPE devclass
      RAISING
        zcx_abapgit_exception.
    METHODS init_objects
      IMPORTING
        !it_objects TYPE zif_abapgit_ortec_mcp=>ty_objects
      RAISING
        zcx_abapgit_ortec_mcp.
    METHODS init_files
      IMPORTING
        !it_files   TYPE zif_abapgit_ortec_mcp=>ty_file_refs
        !iv_package TYPE devclass
        !io_dot     TYPE REF TO zcl_abapgit_dot_abapgit
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
    METHODS set_object_filter.
    CLASS-METHODS bad_request
      IMPORTING
        !iv_text TYPE string
      RAISING
        zcx_abapgit_ortec_mcp.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_scope IMPLEMENTATION.


  METHOD bad_request.
    zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                  iv_code   = `bad_request`
                                  iv_text   = iv_text ).
  ENDMETHOD.


  METHOD contains.

    DATA lv_obj_type TYPE ty_object_key-obj_type.
    DATA lv_obj_name TYPE ty_object_key-obj_name.

    IF mv_full = abap_true.
      rv_contains = abap_true.
      RETURN.
    ENDIF.

    IF mv_type = zif_abapgit_ortec_mcp=>c_scope-files.
      rv_contains = xsdbool( line_exists( mt_files[ path     = iv_path
                                                    filename = iv_filename ] ) ).
      RETURN.
    ENDIF.

    lv_obj_type = iv_obj_type.
    lv_obj_name = iv_obj_name.
    IF lv_obj_type IS INITIAL OR lv_obj_name IS INITIAL.
      " .abapgit.xml and other files without an object: only on explicit request (files scope)
      RETURN.
    ENDIF.

    rv_contains = xsdbool( line_exists( mt_objects[ obj_type = lv_obj_type
                                                    obj_name = lv_obj_name ] ) ).

  ENDMETHOD.


  METHOD create.

    DATA lv_user TYPE syuname.
    DATA lt_trkorrs TYPE ty_trkorrs.

    CREATE OBJECT ro_scope.
    ro_scope->mv_type = to_lower( condense( is_scope-type ) ).

    CASE ro_scope->mv_type.
      WHEN zif_abapgit_ortec_mcp=>c_scope-all.
        IF is_scope-allow_full_scan = abap_false.
          zcx_abapgit_ortec_mcp=>raise(
            iv_status = 400
            iv_code   = `full_scan_not_allowed`
            iv_text   = `Scope "all" serializes the whole repository; set allow_full_scan to true to confirm` ).
        ENDIF.
        ro_scope->mv_full = abap_true.

      WHEN zif_abapgit_ortec_mcp=>c_scope-transport.
        IF is_scope-transports IS INITIAL.
          bad_request( `scope.transports must not be empty` ).
        ENDIF.
        lt_trkorrs = expand_transports( normalize_transports( is_scope-transports ) ).
        ro_scope->init_transports( it_trkorrs = lt_trkorrs
                                   iv_package = iv_package ).

      WHEN zif_abapgit_ortec_mcp=>c_scope-mine.
        lv_user = to_upper( condense( is_scope-user ) ).
        IF lv_user IS INITIAL.
          lv_user = sy-uname.
        ENDIF.
        lt_trkorrs = mine_transports( lv_user ).
        IF lt_trkorrs IS NOT INITIAL.
          ro_scope->init_transports( it_trkorrs = lt_trkorrs
                                     iv_package = iv_package ).
        ENDIF.

      WHEN zif_abapgit_ortec_mcp=>c_scope-objects.
        IF is_scope-objects IS INITIAL.
          bad_request( `scope.objects must not be empty` ).
        ENDIF.
        ro_scope->init_objects( is_scope-objects ).

      WHEN zif_abapgit_ortec_mcp=>c_scope-files.
        IF is_scope-files IS INITIAL.
          bad_request( `scope.files must not be empty` ).
        ENDIF.
        IF io_dot IS NOT BOUND.
          zcx_abapgit_exception=>raise( 'Files scope without .abapgit.xml' ).
        ENDIF.
        ro_scope->init_files( it_files   = is_scope-files
                              iv_package = iv_package
                              io_dot     = io_dot ).

      WHEN OTHERS.
        bad_request( |Unknown scope type "{ is_scope-type }"; use transport, mine, objects, files or all| ).
    ENDCASE.

  ENDMETHOD.


  METHOD expand_transports.

    TYPES:
      BEGIN OF ty_e070,
        trkorr  TYPE e070-trkorr,
        strkorr TYPE e070-strkorr,
      END OF ty_e070.
    DATA lt_e070 TYPE STANDARD TABLE OF ty_e070 WITH DEFAULT KEY.
    DATA lt_range TYPE RANGE OF trkorr.
    DATA ls_range LIKE LINE OF lt_range.
    DATA lt_details TYPE zcx_abapgit_ortec_mcp=>ty_details.
    DATA ls_detail LIKE LINE OF lt_details.
    DATA lv_missing TYPE string.
    FIELD-SYMBOLS <lv_trkorr> LIKE LINE OF it_trkorrs.
    FIELD-SYMBOLS <ls_e070> LIKE LINE OF lt_e070.

    IF it_trkorrs IS INITIAL.
      RETURN.
    ENDIF.

    ls_range-sign   = 'I'.
    ls_range-option = 'EQ'.
    LOOP AT it_trkorrs ASSIGNING <lv_trkorr>.
      ls_range-low = <lv_trkorr>.
      APPEND ls_range TO lt_range.
    ENDLOOP.

    SELECT trkorr, strkorr FROM e070
      WHERE trkorr  IN @lt_range
         OR strkorr IN @lt_range
      INTO TABLE @lt_e070.

    LOOP AT it_trkorrs ASSIGNING <lv_trkorr>.
      READ TABLE lt_e070 WITH KEY trkorr = <lv_trkorr> TRANSPORTING NO FIELDS.
      IF sy-subrc <> 0.
        ls_detail-reason = |{ <lv_trkorr> } not found|.
        APPEND ls_detail TO lt_details.
        lv_missing = lv_missing && | { <lv_trkorr> }|.
      ENDIF.
    ENDLOOP.
    IF lt_details IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status  = 404
                                    iv_code    = `transport_not_found`
                                    iv_text    = |Transport not found:{ lv_missing }|
                                    it_details = lt_details ).
    ENDIF.

    LOOP AT lt_e070 ASSIGNING <ls_e070>.
      APPEND <ls_e070>-trkorr TO rt_trkorrs.
    ENDLOOP.
    SORT rt_trkorrs.
    DELETE ADJACENT DUPLICATES FROM rt_trkorrs.

  ENDMETHOD.


  METHOD get_filter.
    ri_filter = mi_filter.
  ENDMETHOD.


  METHOD get_objects.
    rt_objects = mt_objects.
  ENDMETHOD.


  METHOD get_root_files.
    rt_files = mt_root_files.
  ENDMETHOD.


  METHOD get_trkorrs.
    rt_trkorrs = mt_trkorrs.
  ENDMETHOD.


  METHOD get_type.
    rv_type = mv_type.
  ENDMETHOD.


  METHOD init_files.

    DATA ls_file TYPE ty_file_key.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA ls_key TYPE ty_object_key.
    FIELD-SYMBOLS <ls_file> LIKE LINE OF it_files.

    LOOP AT it_files ASSIGNING <ls_file>.
      ls_file-path     = normalize_path( <ls_file>-path ).
      ls_file-filename = condense( <ls_file>-filename ).
      IF ls_file-filename IS INITIAL OR ls_file-filename CA '/'.
        bad_request( |Invalid file "{ <ls_file>-path }{ <ls_file>-filename }": filename must not be empty or contain "/"| ).
      ENDIF.
      INSERT ls_file INTO TABLE mt_files.

      zcl_abapgit_filename_logic=>file_to_object(
        EXPORTING
          iv_filename = ls_file-filename
          iv_path     = ls_file-path
          iv_devclass = iv_package
          io_dot      = io_dot
        IMPORTING
          es_item     = ls_item ).
      IF ls_item-obj_type IS INITIAL OR ls_item-obj_name IS INITIAL.
        INSERT ls_file INTO TABLE mt_root_files.
      ELSE.
        ls_key-obj_type = ls_item-obj_type.
        ls_key-obj_name = ls_item-obj_name.
        INSERT ls_key INTO TABLE mt_objects.
      ENDIF.
    ENDLOOP.

    set_object_filter( ).

  ENDMETHOD.


  METHOD init_objects.

    DATA ls_key TYPE ty_object_key.
    FIELD-SYMBOLS <ls_object> LIKE LINE OF it_objects.

    LOOP AT it_objects ASSIGNING <ls_object>.
      ls_key-obj_type = to_upper( condense( <ls_object>-type ) ).
      " Trim only: some names (SICF: name, blanks, GUID) contain significant inner blanks
      ls_key-obj_name = to_upper( replace( val  = <ls_object>-name
                                           pcre = `^\s+|\s+$`
                                           with = ``
                                           occ  = 0 ) ).
      IF ls_key-obj_type IS INITIAL OR ls_key-obj_name IS INITIAL.
        bad_request( `Every scope object needs type and name` ).
      ENDIF.
      INSERT ls_key INTO TABLE mt_objects.
    ENDLOOP.

    set_object_filter( ).

  ENDMETHOD.


  METHOD init_transports.

    DATA lo_filter TYPE REF TO zcl_abapgit_object_filter_tran.
    DATA lt_range TYPE zif_abapgit_definitions=>ty_trrngtrkor_tt.
    DATA ls_range LIKE LINE OF lt_range.
    DATA lt_tadir TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_key TYPE ty_object_key.
    DATA lv_root_in_e071 TYPE abap_bool.
    FIELD-SYMBOLS <lv_trkorr> LIKE LINE OF it_trkorrs.
    FIELD-SYMBOLS <ls_tadir> LIKE LINE OF lt_tadir.

    mt_trkorrs = it_trkorrs.
    IF it_trkorrs IS INITIAL.
      RETURN.
    ENDIF.

    ls_range-sign   = 'I'.
    ls_range-option = 'EQ'.
    LOOP AT it_trkorrs ASSIGNING <lv_trkorr>.
      ls_range-low = <lv_trkorr>.
      APPEND ls_range TO lt_range.
    ENDLOOP.

    " same filter class as Stage > By Transport (incl. LIMU -> R3TR); it always adds R3TR DEVC <root>
    CREATE OBJECT lo_filter.
    TRY.
        lo_filter->set_filter_values( iv_package  = iv_package
                                      it_r_trkorr = lt_range ).
      CATCH zcx_abapgit_exception.
        " no objects in the transports: empty scope
        RETURN.
    ENDTRY.
    lt_tadir = lo_filter->zif_abapgit_object_filter~get_filter( ).

    SELECT SINGLE @abap_true FROM e071
      WHERE trkorr   IN @lt_range
        AND pgmid    = 'R3TR'
        AND object   = 'DEVC'
        AND obj_name = @iv_package
      INTO @lv_root_in_e071.

    LOOP AT lt_tadir ASSIGNING <ls_tadir> WHERE pgmid = 'R3TR'.
      IF <ls_tadir>-object = 'DEVC' AND <ls_tadir>-obj_name = iv_package AND lv_root_in_e071 = abap_false.
        CONTINUE.
      ENDIF.
      ls_key-obj_type = <ls_tadir>-object.
      ls_key-obj_name = <ls_tadir>-obj_name.
      INSERT ls_key INTO TABLE mt_objects.
    ENDLOOP.

    IF mt_objects IS NOT INITIAL.
      mi_filter = lo_filter.
    ENDIF.

  ENDMETHOD.


  METHOD is_empty.
    rv_empty = xsdbool( mv_full = abap_false AND mt_objects IS INITIAL AND mt_root_files IS INITIAL ).
  ENDMETHOD.


  METHOD is_full.
    rv_full = mv_full.
  ENDMETHOD.


  METHOD mine_transports.

    " tasks of the user (any status) in modifiable requests
    SELECT task~trkorr FROM e070 AS task
      INNER JOIN e070 AS request ON request~trkorr = task~strkorr
      WHERE task~as4user      = @iv_user
        AND request~trstatus IN ('D','L')
      INTO TABLE @rt_trkorrs.

    " request-level entries of the user's own modifiable requests (objects of released tasks)
    SELECT trkorr FROM e070
      WHERE as4user   = @iv_user
        AND strkorr   = @space
        AND trstatus IN ('D','L')
      APPENDING TABLE @rt_trkorrs.

    SORT rt_trkorrs.
    DELETE ADJACENT DUPLICATES FROM rt_trkorrs.

  ENDMETHOD.


  METHOD normalize_path.
    rv_path = condense( iv_path ).
    IF rv_path IS INITIAL OR rv_path(1) <> '/'.
      rv_path = `/` && rv_path.
    ENDIF.
    IF substring( val = rv_path
                  off = strlen( rv_path ) - 1 ) <> '/'.
      rv_path = rv_path && `/`.
    ENDIF.
  ENDMETHOD.


  METHOD normalize_transports.

    DATA lv_text TYPE string.
    DATA lv_trkorr TYPE trkorr.
    DATA lt_details TYPE zcx_abapgit_ortec_mcp=>ty_details.
    DATA ls_detail LIKE LINE OF lt_details.
    DATA lv_invalid TYPE string.

    LOOP AT it_transports INTO lv_text.
      lv_text = to_upper( condense( lv_text ) ).
      IF NOT matches( val  = lv_text
                      pcre = `^[A-Z0-9]{3}K[A-Z0-9]{6}$` ).
        ls_detail-reason = |"{ lv_text }" is not a transport number|.
        APPEND ls_detail TO lt_details.
        lv_invalid = lv_invalid && | "{ lv_text }"|.
        CONTINUE.
      ENDIF.
      lv_trkorr = lv_text.
      APPEND lv_trkorr TO rt_trkorrs.
    ENDLOOP.

    IF lt_details IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status  = 400
                                    iv_code    = `invalid_transport`
                                    iv_text    = |Invalid transport number:{ lv_invalid } (expected e.g. ES4K900123)|
                                    it_details = lt_details ).
    ENDIF.

    SORT rt_trkorrs.
    DELETE ADJACENT DUPLICATES FROM rt_trkorrs.

  ENDMETHOD.


  METHOD set_object_filter.

    DATA lt_tadir TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_tadir LIKE LINE OF lt_tadir.
    FIELD-SYMBOLS <ls_key> LIKE LINE OF mt_objects.

    IF mt_objects IS INITIAL.
      RETURN.
    ENDIF.

    LOOP AT mt_objects ASSIGNING <ls_key>.
      CLEAR ls_tadir.
      ls_tadir-pgmid    = 'R3TR'.
      ls_tadir-object   = <ls_key>-obj_type.
      ls_tadir-obj_name = <ls_key>-obj_name.
      APPEND ls_tadir TO lt_tadir.
    ENDLOOP.

    CREATE OBJECT mi_filter TYPE zcl_abapgit_object_filter_obj
      EXPORTING
        it_filter = lt_tadir.

  ENDMETHOD.
ENDCLASS.
