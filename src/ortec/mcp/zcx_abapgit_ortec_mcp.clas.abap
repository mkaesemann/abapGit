"! Error of the ORTEC abapGit Agent API. Carries the HTTP status, a stable
"! machine-readable error code and optional per-file details, so the router
"! can render the JSON error body without guessing.
CLASS zcx_abapgit_ortec_mcp DEFINITION
  PUBLIC
  INHERITING FROM cx_static_check
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES:
      BEGIN OF ty_detail,
        path     TYPE string,
        filename TYPE string,
        reason   TYPE string,
      END OF ty_detail,
      ty_details TYPE STANDARD TABLE OF ty_detail WITH DEFAULT KEY.

    "! HTTP status code (400, 401, 403, 404, 405, 409, 422, 500)
    DATA mv_status TYPE i READ-ONLY.
    "! Stable error code, e.g. remote_changed
    DATA mv_code TYPE string READ-ONLY.
    "! Human readable message
    DATA mv_text TYPE string READ-ONLY.
    "! Optional per-file details
    DATA mt_details TYPE ty_details READ-ONLY.

    METHODS constructor
      IMPORTING
        iv_status  TYPE i DEFAULT 500
        iv_code    TYPE string DEFAULT `internal_error`
        iv_text    TYPE string OPTIONAL
        it_details TYPE ty_details OPTIONAL
        previous   TYPE REF TO cx_root OPTIONAL.

    "! Raise with status, code and message
    CLASS-METHODS raise
      IMPORTING
        iv_status   TYPE i
        iv_code     TYPE string
        iv_text     TYPE string
        it_details  TYPE ty_details OPTIONAL
        ix_previous TYPE REF TO cx_root OPTIONAL
      RAISING
        zcx_abapgit_ortec_mcp.

    METHODS get_text REDEFINITION.

  PROTECTED SECTION.
  PRIVATE SECTION.
ENDCLASS.



CLASS zcx_abapgit_ortec_mcp IMPLEMENTATION.


  METHOD constructor ##ADT_SUPPRESS_GENERATION.
    super->constructor( previous = previous ).
    mv_status  = iv_status.
    mv_code    = iv_code.
    mv_text    = iv_text.
    mt_details = it_details.
  ENDMETHOD.


  METHOD get_text.
    IF mv_text IS NOT INITIAL.
      result = mv_text.
    ELSE.
      result = super->get_text( ).
    ENDIF.
  ENDMETHOD.


  METHOD raise.
    RAISE EXCEPTION TYPE zcx_abapgit_ortec_mcp
      EXPORTING
        iv_status  = iv_status
        iv_code    = iv_code
        iv_text    = iv_text
        it_details = it_details
        previous   = ix_previous.
  ENDMETHOD.
ENDCLASS.

