"! ICF handler of the abapGit Agent API (SICF node /sap/bc/zabapgit_api, docs/ortec/agent-api, sections 5 and 10).
"! Maps the HTTP request to the router and back. Authorization gate: S_TCODE ZABAPGIT and the abapGit authorization exit.
"! On an error response it rolls back, because the end of the ICF request would commit partial writes.
CLASS zcl_abapgit_ortec_mcp_http DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    INTERFACES if_http_extension.

    "! Same gate as the abapGit transaction (section 5.1)
    CLASS-METHODS is_authorized
      RETURNING
        VALUE(rv_allowed) TYPE abap_bool.
    CLASS-METHODS reason_phrase
      IMPORTING
        !iv_status       TYPE i
      RETURNING
        VALUE(rv_reason) TYPE string.

  PROTECTED SECTION.
  PRIVATE SECTION.

    CLASS-METHODS read_request
      IMPORTING
        !ii_request       TYPE REF TO if_http_request
      RETURNING
        VALUE(rs_request) TYPE zcl_abapgit_ortec_mcp_router=>ty_request.
ENDCLASS.



CLASS zcl_abapgit_ortec_mcp_http IMPLEMENTATION.


  METHOD if_http_extension~handle_request.

    DATA ls_request  TYPE zcl_abapgit_ortec_mcp_router=>ty_request.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.
    DATA lo_service  TYPE REF TO zcl_abapgit_ortec_mcp_service.
    DATA lo_router   TYPE REF TO zcl_abapgit_ortec_mcp_router.
    DATA lx_error    TYPE REF TO cx_root.

    TRY.
        IF is_authorized( ) = abap_false.
          ls_response = zcl_abapgit_ortec_mcp_router=>error_response(
            iv_status = 403
            iv_code   = `forbidden`
            iv_text   = |User { sy-uname } may not use abapGit (S_TCODE ZABAPGIT or the abapGit authorization exit)| ).
        ELSE.
          ls_request = read_request( server->request ).
          " Git credentials live only in this request (section 5.3)
          lo_service = NEW #( iv_git_user     = server->request->get_header_field( `x-git-username` )
                              iv_git_password = server->request->get_header_field( `x-git-password` ) ).
          lo_router = NEW #( lo_service ).
          ls_response = lo_router->handle( ls_request ).
        ENDIF.
      CATCH cx_root INTO lx_error.
        ls_response = zcl_abapgit_ortec_mcp_router=>exception_response( lx_error ).
    ENDTRY.

    IF ls_response-status >= 400.
      ROLLBACK WORK.                                   "#EC CI_ROLLBACK
    ENDIF.
    zcl_abapgit_login_manager=>clear( ).

    server->response->set_status( code   = ls_response-status
                                  reason = reason_phrase( ls_response-status ) ).
    server->response->set_header_field( name  = `content-type`
                                        value = `application/json; charset=utf-8` ).
    server->response->set_header_field( name  = `cache-control`
                                        value = `no-store` ).
    server->response->set_cdata( ls_response-body ).

  ENDMETHOD.


  METHOD is_authorized.

    AUTHORITY-CHECK OBJECT 'S_TCODE' ID 'TCD' FIELD 'ZABAPGIT'.
    IF sy-subrc <> 0.
      RETURN.
    ENDIF.
    rv_allowed = zcl_abapgit_auth=>is_allowed( zif_abapgit_auth=>c_authorization-startup ).

  ENDMETHOD.


  METHOD read_request.

    rs_request-method         = ii_request->get_header_field( if_http_header_fields_sap=>request_method ).
    rs_request-path           = ii_request->get_header_field( if_http_header_fields_sap=>path_info ).
    rs_request-content_type   = ii_request->get_header_field( if_http_header_fields=>content_type ).
    rs_request-requested_with = ii_request->get_header_field( `x-requested-with` ).
    rs_request-body           = ii_request->get_cdata( ).
    ii_request->get_form_fields( CHANGING fields = rs_request-query ).

  ENDMETHOD.


  METHOD reason_phrase.

    CASE iv_status.
      WHEN 200.
        rv_reason = `OK`.
      WHEN 400.
        rv_reason = `Bad Request`.
      WHEN 401.
        rv_reason = `Unauthorized`.
      WHEN 403.
        rv_reason = `Forbidden`.
      WHEN 404.
        rv_reason = `Not Found`.
      WHEN 405.
        rv_reason = `Method Not Allowed`.
      WHEN 409.
        rv_reason = `Conflict`.
      WHEN 422.
        rv_reason = `Unprocessable Entity`.
      WHEN OTHERS.
        rv_reason = `Internal Server Error`.
    ENDCASE.

  ENDMETHOD.
ENDCLASS.

