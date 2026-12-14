"! Router of the abapGit Agent API (docs/ortec/agent-api, sections 5.2, 10, 10.2, 11): path and method dispatch,
"! CSRF rule, JSON parsing with request defaults, JSON responses and the mapping of exceptions to error bodies.
"! It knows no ICF classes, so it is unit-tested with a service test double.
CLASS zcl_abapgit_ortec_mcp_router DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES:
      BEGIN OF ty_request,
        "! GET or POST
        method         TYPE string,
        "! path below the ICF node, e.g. /v1/repos/000000000042/status
        path           TYPE string,
        "! query parameters
        query          TYPE tihttpnvp,
        content_type   TYPE string,
        "! header X-Requested-With
        requested_with TYPE string,
        body           TYPE string,
      END OF ty_request.

    TYPES:
      BEGIN OF ty_response,
        status TYPE i,
        body   TYPE string,
      END OF ty_response.

    CONSTANTS c_requested_with TYPE string VALUE `abapgit-agent-api`.

    METHODS constructor
      IMPORTING
        !ii_service TYPE REF TO zif_abapgit_ortec_mcp_service.
    "! Never raises: every error becomes an error response
    METHODS handle
      IMPORTING
        !is_request        TYPE ty_request
      RETURNING
        VALUE(rs_response) TYPE ty_response.
    "! Error body of section 11
    CLASS-METHODS error_response
      IMPORTING
        !iv_status         TYPE i
        !iv_code           TYPE string
        !iv_text           TYPE string
        !it_details        TYPE zcx_abapgit_ortec_mcp=>ty_details OPTIONAL
      RETURNING
        VALUE(rs_response) TYPE ty_response.
    "! Response for any exception (section 11)
    CLASS-METHODS exception_response
      IMPORTING
        !ix_error          TYPE REF TO cx_root
      RETURNING
        VALUE(rs_response) TYPE ty_response.

  PROTECTED SECTION.
  PRIVATE SECTION.

    DATA mi_service TYPE REF TO zif_abapgit_ortec_mcp_service.

    "! JSON of any ABAP value; every key is written, also empty ones (section 10.2)
    CLASS-METHODS to_json
      IMPORTING
        !iv_data       TYPE any
      RETURNING
        VALUE(rv_json) TYPE string
      RAISING
        zcx_abapgit_ajson_error.
    CLASS-METHODS ok
      IMPORTING
        !iv_data           TYPE any
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ajson_error.
    CLASS-METHODS not_found
      IMPORTING
        !is_request TYPE ty_request
      RAISING
        zcx_abapgit_ortec_mcp.
    CLASS-METHODS require_method
      IMPORTING
        !is_request TYPE ty_request
        !iv_method  TYPE string
      RAISING
        zcx_abapgit_ortec_mcp.
    "! CSRF rule (section 5.2) and JSON parsing; an empty body is {}
    CLASS-METHODS parse_body
      IMPORTING
        !is_request    TYPE ty_request
      RETURNING
        VALUE(ri_json) TYPE REF TO zif_abapgit_ajson
      RAISING
        zcx_abapgit_ortec_mcp.
    CLASS-METHODS to_abap
      IMPORTING
        !ii_json      TYPE REF TO zif_abapgit_ajson
      EXPORTING
        !es_container TYPE any
      RAISING
        zcx_abapgit_ortec_mcp.
    CLASS-METHODS get_query
      IMPORTING
        !is_request     TYPE ty_request
        !iv_name        TYPE string
      RETURNING
        VALUE(rv_value) TYPE string.
    CLASS-METHODS get_query_bool
      IMPORTING
        !is_request     TYPE ty_request
        !iv_name        TYPE string
      RETURNING
        VALUE(rv_value) TYPE abap_bool.
    CLASS-METHODS get_query_int
      IMPORTING
        !is_request     TYPE ty_request
        !iv_name        TYPE string
        !iv_default     TYPE i
      RETURNING
        VALUE(rv_value) TYPE i
      RAISING
        zcx_abapgit_ortec_mcp.

    METHODS dispatch
      IMPORTING
        !is_request        TYPE ty_request
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS dispatch_repo
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
        !iv_action         TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS post_status
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS post_diff
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS post_stage_patch
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS post_branch
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
    METHODS post_commit
      IMPORTING
        !is_request        TYPE ty_request
        !iv_key            TYPE string
      RETURNING
        VALUE(rs_response) TYPE ty_response
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception
        zcx_abapgit_ajson_error.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_router IMPLEMENTATION.


  METHOD constructor.
    mi_service = ii_service.
  ENDMETHOD.


  METHOD dispatch.

    DATA lt_segments TYPE string_table.
    DATA lv_segment  TYPE string.

    SPLIT is_request-path AT '/' INTO TABLE lt_segments.
    DELETE lt_segments WHERE table_line IS INITIAL.

    READ TABLE lt_segments INTO lv_segment INDEX 1.
    IF sy-subrc <> 0 OR lv_segment <> `v1`.
      not_found( is_request ).
    ENDIF.
    DELETE lt_segments INDEX 1.

    CASE lines( lt_segments ).
      WHEN 1.
        READ TABLE lt_segments INTO lv_segment INDEX 1.
        CASE lv_segment.
          WHEN `info`.
            require_method( is_request = is_request
                            iv_method  = `GET` ).
            rs_response = ok( mi_service->get_info( ) ).
          WHEN `repos`.
            require_method( is_request = is_request
                            iv_method  = `GET` ).
            rs_response = ok( mi_service->list_repos( iv_package = get_query( is_request = is_request
                                                                              iv_name    = `package` )
                                                      iv_name    = get_query( is_request = is_request
                                                                              iv_name    = `name` ) ) ).
          WHEN `transports`.
            require_method( is_request = is_request
                            iv_method  = `GET` ).
            rs_response = ok( mi_service->list_transports(
              iv_user                   = get_query( is_request = is_request
                                                     iv_name    = `user` )
              iv_include_released_tasks = get_query_bool( is_request = is_request
                                                          iv_name    = `include_released_tasks` ) ) ).
          WHEN OTHERS.
            not_found( is_request ).
        ENDCASE.

      WHEN 2 OR 3.
        READ TABLE lt_segments INTO lv_segment INDEX 1.
        IF lv_segment <> `repos`.
          not_found( is_request ).
        ENDIF.
        READ TABLE lt_segments INTO lv_segment INDEX 3.
        IF sy-subrc <> 0.
          CLEAR lv_segment.
        ENDIF.
        rs_response = dispatch_repo( is_request = is_request
                                     iv_key     = lt_segments[ 2 ]
                                     iv_action  = lv_segment ).

      WHEN OTHERS.
        not_found( is_request ).
    ENDCASE.

  ENDMETHOD.


  METHOD dispatch_repo.

    DATA ls_checkout   TYPE zif_abapgit_ortec_mcp=>ty_checkout_request.
    DATA ls_stage      TYPE zif_abapgit_ortec_mcp=>ty_stage_request.
    DATA ls_unstage    TYPE zif_abapgit_ortec_mcp=>ty_unstage_request.
    DATA ls_delete     TYPE zif_abapgit_ortec_mcp=>ty_delete_branch_request.
    DATA ls_rename     TYPE zif_abapgit_ortec_mcp=>ty_rename_branch_request.
    DATA ls_tag        TYPE zif_abapgit_ortec_mcp=>ty_tag_request.
    DATA ls_delete_tag TYPE zif_abapgit_ortec_mcp=>ty_delete_tag_request.

    CASE iv_action.
      WHEN ``.
        require_method( is_request = is_request
                        iv_method  = `GET` ).
        rs_response = ok( mi_service->get_repo( iv_key    = iv_key
                                                iv_remote = get_query_bool( is_request = is_request
                                                                            iv_name    = `remote` ) ) ).
      WHEN `branches`.
        IF to_upper( is_request-method ) = `POST`.
          rs_response = post_branch( is_request = is_request
                                     iv_key     = iv_key ).
        ELSE.
          require_method( is_request = is_request
                          iv_method  = `GET` ).
          rs_response = ok( mi_service->list_branches( iv_key ) ).
        ENDIF.
      WHEN `delete-branch`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_delete ).
        rs_response = ok( mi_service->delete_branch( iv_key     = iv_key
                                                     is_request = ls_delete ) ).
      WHEN `rename-branch`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_rename ).
        rs_response = ok( mi_service->rename_branch( iv_key     = iv_key
                                                     is_request = ls_rename ) ).
      WHEN `tags`.
        IF to_upper( is_request-method ) = `POST`.
          to_abap( EXPORTING ii_json      = parse_body( is_request )
                   IMPORTING es_container = ls_tag ).
          rs_response = ok( mi_service->create_tag( iv_key     = iv_key
                                                    is_request = ls_tag ) ).
        ELSE.
          require_method( is_request = is_request
                          iv_method  = `GET` ).
          rs_response = ok( mi_service->list_tags( iv_key ) ).
        ENDIF.
      WHEN `delete-tag`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_delete_tag ).
        rs_response = ok( mi_service->delete_tag( iv_key     = iv_key
                                                  is_request = ls_delete_tag ) ).
      WHEN `checkout`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_checkout ).
        rs_response = ok( mi_service->checkout( iv_key     = iv_key
                                                is_request = ls_checkout ) ).
      WHEN `status`.
        rs_response = post_status( is_request = is_request
                                   iv_key     = iv_key ).
      WHEN `diff`.
        rs_response = post_diff( is_request = is_request
                                 iv_key     = iv_key ).
      WHEN `stage`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_stage ).
        rs_response = ok( mi_service->stage( iv_key     = iv_key
                                             is_request = ls_stage ) ).
      WHEN `stage-patch`.
        rs_response = post_stage_patch( is_request = is_request
                                        iv_key     = iv_key ).
      WHEN `unstage`.
        require_method( is_request = is_request
                        iv_method  = `POST` ).
        to_abap( EXPORTING ii_json      = parse_body( is_request )
                 IMPORTING es_container = ls_unstage ).
        rs_response = ok( mi_service->unstage( iv_key     = iv_key
                                               is_request = ls_unstage ) ).
      WHEN `index`.
        require_method( is_request = is_request
                        iv_method  = `GET` ).
        rs_response = ok( mi_service->get_index(
          iv_key     = iv_key
          iv_diff    = get_query_bool( is_request = is_request
                                       iv_name    = `diff` )
          iv_context = get_query_int( is_request = is_request
                                      iv_name    = `context`
                                      iv_default = zif_abapgit_ortec_mcp=>c_default-context ) ) ).
      WHEN `commit-proposal`.
        require_method( is_request = is_request
                        iv_method  = `GET` ).
        rs_response = ok( mi_service->commit_proposal( iv_key ) ).
      WHEN `commit`.
        rs_response = post_commit( is_request = is_request
                                   iv_key     = iv_key ).
      WHEN OTHERS.
        not_found( is_request ).
    ENDCASE.

  ENDMETHOD.


  METHOD error_response.

    DATA ls_error  TYPE zif_abapgit_ortec_mcp=>ty_error.
    DATA ls_detail LIKE LINE OF it_details.

    ls_error-error-status  = iv_status.
    ls_error-error-code    = iv_code.
    ls_error-error-message = iv_text.
    LOOP AT it_details INTO ls_detail.
      APPEND CORRESPONDING #( ls_detail ) TO ls_error-error-details.
    ENDLOOP.

    rs_response-status = iv_status.
    TRY.
        rs_response-body = to_json( ls_error ).
      CATCH zcx_abapgit_ajson_error.
        " Cannot happen for this flat structure; keep the status in any case
        rs_response-body = |\{"error":\{"status":{ iv_status },"code":"{ iv_code }","message":"","details":[]\}\}|.
    ENDTRY.

  ENDMETHOD.


  METHOD exception_response.

    DATA lx_api  TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA lv_text TYPE string.
    DATA ls_git  TYPE zcl_abapgit_ortec_mcp_rules=>ty_git_error.

    lv_text = ix_error->get_text( ).

    IF ix_error IS INSTANCE OF zcx_abapgit_ortec_mcp.
      lx_api ?= ix_error.
      rs_response = error_response( iv_status  = lx_api->mv_status
                                    iv_code    = lx_api->mv_code
                                    iv_text    = lx_api->mv_text
                                    it_details = lx_api->mt_details ).
    ELSEIF ix_error IS INSTANCE OF zcx_abapgit_ajson_error.
      rs_response = error_response( iv_status = 400
                                    iv_code   = `invalid_json`
                                    iv_text   = lv_text ).
    ELSEIF ix_error IS INSTANCE OF zcx_abapgit_exception.
      ls_git = zcl_abapgit_ortec_mcp_rules=>git_remote_error( lv_text ).
      IF ls_git-status <> 0.
        rs_response = error_response( iv_status = ls_git-status
                                      iv_code   = ls_git-code
                                      iv_text   = lv_text ).
      ELSE.
        rs_response = error_response( iv_status = 422
                                      iv_code   = `abapgit_error`
                                      iv_text   = lv_text ).
      ENDIF.
    ELSE.
      rs_response = error_response( iv_status = 500
                                    iv_code   = `internal_error`
                                    iv_text   = |{ cl_abap_classdescr=>get_class_name( ix_error ) }: { lv_text }| ).
    ENDIF.

  ENDMETHOD.


  METHOD get_query.

    DATA ls_field LIKE LINE OF is_request-query.

    LOOP AT is_request-query INTO ls_field.
      IF to_lower( ls_field-name ) = iv_name.
        rv_value = condense( ls_field-value ).
        RETURN.
      ENDIF.
    ENDLOOP.

  ENDMETHOD.


  METHOD get_query_bool.

    DATA lv_value TYPE string.

    lv_value = to_lower( get_query( is_request = is_request
                                    iv_name    = iv_name ) ).
    rv_value = xsdbool( lv_value = `true` OR lv_value = `x` OR lv_value = `1` ).

  ENDMETHOD.


  METHOD get_query_int.

    DATA lv_value TYPE string.

    lv_value = get_query( is_request = is_request
                          iv_name    = iv_name ).
    IF lv_value IS INITIAL.
      rv_value = iv_default.
      RETURN.
    ENDIF.
    IF find( val = lv_value pcre = `^-?[0-9]{1,9}$` ) < 0.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `bad_request`
                                    iv_text   = |Query parameter { iv_name } must be an integer| ).
    ENDIF.
    rv_value = lv_value.

  ENDMETHOD.


  METHOD handle.

    DATA lx_error TYPE REF TO cx_root.

    TRY.
        rs_response = dispatch( is_request ).
      CATCH cx_root INTO lx_error.
        rs_response = exception_response( lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD not_found.
    zcx_abapgit_ortec_mcp=>raise( iv_status = 404
                                  iv_code   = `not_found`
                                  iv_text   = |No endpoint { to_upper( is_request-method ) } { is_request-path }| ).
  ENDMETHOD.


  METHOD ok.
    rs_response-status = 200.
    rs_response-body   = to_json( iv_data ).
  ENDMETHOD.


  METHOD parse_body.

    DATA lv_body  TYPE string.
    DATA lx_error TYPE REF TO zcx_abapgit_ajson_error.

    " A cross-site browser request cannot send this content type and header without a CORS preflight (section 5.2)
    IF find( val = to_lower( is_request-content_type ) sub = `application/json` ) <> 0
        OR is_request-requested_with <> c_requested_with.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 400
        iv_code   = `csrf_check_failed`
        iv_text   = |POST requests need Content-Type: application/json and X-Requested-With: { c_requested_with }| ).
    ENDIF.

    lv_body = is_request-body.
    IF condense( lv_body ) = ``.
      lv_body = `{}`.
    ENDIF.

    TRY.
        ri_json = zcl_abapgit_ajson=>parse( lv_body ).
      CATCH zcx_abapgit_ajson_error INTO lx_error.
        zcx_abapgit_ortec_mcp=>raise( iv_status   = 400
                                      iv_code     = `invalid_json`
                                      iv_text     = |Request body is not valid JSON: { lx_error->get_text( ) }|
                                      ix_previous = lx_error ).
    ENDTRY.

    IF ri_json->get_node_type( `/` ) <> zif_abapgit_ajson_types=>node_type-object.
      zcx_abapgit_ortec_mcp=>raise( iv_status = 400
                                    iv_code   = `invalid_json`
                                    iv_text   = `Request body must be a JSON object` ).
    ENDIF.

  ENDMETHOD.


  METHOD post_branch.

    DATA li_json    TYPE REF TO zif_abapgit_ajson.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_branch_request.

    li_json = parse_body( is_request ).
    to_abap( EXPORTING ii_json      = li_json
             IMPORTING es_container = ls_request ).
    IF li_json->exists( `/switch` ) = abap_false.
      ls_request-switch = abap_true.
    ENDIF.
    rs_response = ok( mi_service->create_branch( iv_key     = iv_key
                                                 is_request = ls_request ) ).

  ENDMETHOD.


  METHOD post_commit.

    DATA li_json    TYPE REF TO zif_abapgit_ajson.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_commit_request.

    require_method( is_request = is_request
                    iv_method  = `POST` ).
    li_json = parse_body( is_request ).
    to_abap( EXPORTING ii_json      = li_json
             IMPORTING es_container = ls_request ).
    IF li_json->exists( `/append_transport_refs` ) = abap_false.
      ls_request-append_transport_refs = abap_true.
    ENDIF.
    rs_response = ok( mi_service->commit( iv_key     = iv_key
                                          is_request = ls_request ) ).

  ENDMETHOD.


  METHOD post_diff.

    DATA li_json    TYPE REF TO zif_abapgit_ajson.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_diff_request.

    require_method( is_request = is_request
                    iv_method  = `POST` ).
    li_json = parse_body( is_request ).
    to_abap( EXPORTING ii_json      = li_json
             IMPORTING es_container = ls_request ).
    IF li_json->exists( `/context` ) = abap_false.
      ls_request-context = zif_abapgit_ortec_mcp=>c_default-context.
    ENDIF.
    IF li_json->exists( `/max_bytes` ) = abap_false.
      ls_request-max_bytes = zif_abapgit_ortec_mcp=>c_default-max_bytes.
    ENDIF.
    rs_response = ok( mi_service->diff( iv_key     = iv_key
                                        is_request = ls_request ) ).

  ENDMETHOD.


  METHOD post_stage_patch.

    DATA li_json    TYPE REF TO zif_abapgit_ajson.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_patch_request.
    DATA lv_index   TYPE i.

    FIELD-SYMBOLS <ls_patch> LIKE LINE OF ls_request-patches.

    require_method( is_request = is_request
                    iv_method  = `POST` ).
    li_json = parse_body( is_request ).
    to_abap( EXPORTING ii_json      = li_json
             IMPORTING es_container = ls_request ).
    LOOP AT ls_request-patches ASSIGNING <ls_patch>.
      lv_index = sy-tabix.
      IF li_json->exists( |/patches/{ lv_index }/context| ) = abap_false.
        <ls_patch>-context = zif_abapgit_ortec_mcp=>c_default-context.
      ENDIF.
    ENDLOOP.
    rs_response = ok( mi_service->stage_patch( iv_key     = iv_key
                                               is_request = ls_request ) ).

  ENDMETHOD.


  METHOD post_status.

    DATA li_json    TYPE REF TO zif_abapgit_ajson.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_status_request.

    require_method( is_request = is_request
                    iv_method  = `POST` ).
    li_json = parse_body( is_request ).
    to_abap( EXPORTING ii_json      = li_json
             IMPORTING es_container = ls_request ).
    IF li_json->exists( `/limit` ) = abap_false.
      ls_request-limit = zif_abapgit_ortec_mcp=>c_default-limit.
    ENDIF.
    rs_response = ok( mi_service->status( iv_key     = iv_key
                                          is_request = ls_request ) ).

  ENDMETHOD.


  METHOD require_method.
    IF to_upper( is_request-method ) <> iv_method.
      zcx_abapgit_ortec_mcp=>raise(
        iv_status = 405
        iv_code   = `method_not_allowed`
        iv_text   = |{ to_upper( is_request-method ) } is not allowed for { is_request-path }; use { iv_method }| ).
    ENDIF.
  ENDMETHOD.


  METHOD to_abap.

    DATA lx_error TYPE REF TO zcx_abapgit_ajson_error.

    CLEAR es_container.
    TRY.
        " Unknown keys are ignored (additive evolution, section 10.2)
        ii_json->to_abap( EXPORTING iv_corresponding = abap_true
                          IMPORTING ev_container     = es_container ).
      CATCH zcx_abapgit_ajson_error INTO lx_error.
        zcx_abapgit_ortec_mcp=>raise( iv_status   = 400
                                      iv_code     = `invalid_json`
                                      iv_text     = |Request body does not match the API: { lx_error->get_text( ) }|
                                      ix_previous = lx_error ).
    ENDTRY.

  ENDMETHOD.


  METHOD to_json.

    DATA li_json TYPE REF TO zif_abapgit_ajson.

    li_json = zcl_abapgit_ajson=>new( iv_keep_item_order = abap_true ).
    li_json->set( iv_path         = `/`
                  iv_val          = iv_data
                  iv_ignore_empty = abap_false ).
    rv_json = li_json->stringify( ).

  ENDMETHOD.
ENDCLASS.

