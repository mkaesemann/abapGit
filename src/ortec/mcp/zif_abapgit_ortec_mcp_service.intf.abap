"! Use cases of the abapGit Agent API, one method per endpoint (docs/ortec/agent-api, section 10).
"! The router calls this interface, so it can be unit-tested with a test double.
INTERFACE zif_abapgit_ortec_mcp_service
  PUBLIC.

  "! 1 GET /info
  METHODS get_info
    RETURNING
      VALUE(rs_info) TYPE zif_abapgit_ortec_mcp=>ty_info
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 2 GET /repos
  METHODS list_repos
    IMPORTING
      !iv_package      TYPE string OPTIONAL
      !iv_name         TYPE string OPTIONAL
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_repos_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 3 GET /repos/{key}
  METHODS get_repo
    IMPORTING
      !iv_key        TYPE string
      !iv_remote     TYPE abap_bool DEFAULT abap_false
    RETURNING
      VALUE(rs_repo) TYPE zif_abapgit_ortec_mcp=>ty_repo
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 4 GET /repos/{key}/branches
  METHODS list_branches
    IMPORTING
      !iv_key          TYPE string
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_branches_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 5 POST /repos/{key}/checkout
  METHODS checkout
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_checkout_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_checkout_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 6 POST /repos/{key}/branches
  METHODS create_branch
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_branch_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_branch_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 7 GET /transports
  METHODS list_transports
    IMPORTING
      !iv_user                   TYPE string OPTIONAL
      !iv_include_released_tasks TYPE abap_bool DEFAULT abap_false
    RETURNING
      VALUE(rs_result)           TYPE zif_abapgit_ortec_mcp=>ty_transports_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 8 POST /repos/{key}/status
  METHODS status
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_status_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_status_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 9 POST /repos/{key}/diff
  METHODS diff
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_diff_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_diff_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 10 POST /repos/{key}/stage
  METHODS stage
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_stage_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_stage_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 11 POST /repos/{key}/stage-patch
  METHODS stage_patch
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_patch_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_stage_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 12 POST /repos/{key}/unstage
  METHODS unstage
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_unstage_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_unstage_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 13 GET /repos/{key}/index
  METHODS get_index
    IMPORTING
      !iv_key          TYPE string
      !iv_diff         TYPE abap_bool DEFAULT abap_false
      !iv_context      TYPE i DEFAULT zif_abapgit_ortec_mcp=>c_default-context
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_index_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 14 GET /repos/{key}/commit-proposal
  METHODS commit_proposal
    IMPORTING
      !iv_key          TYPE string
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_proposal
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 15 POST /repos/{key}/commit
  METHODS commit
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_commit_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_commit_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 16 POST /repos/{key}/delete-branch
  METHODS delete_branch
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_delete_branch_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_delete_branch_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 17 POST /repos/{key}/rename-branch
  METHODS rename_branch
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_rename_branch_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_rename_branch_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 18 GET /repos/{key}/tags
  METHODS list_tags
    IMPORTING
      !iv_key          TYPE string
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_tags_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 19 POST /repos/{key}/tags
  METHODS create_tag
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_tag_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_tag_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

  "! 20 POST /repos/{key}/delete-tag
  METHODS delete_tag
    IMPORTING
      !iv_key          TYPE string
      !is_request      TYPE zif_abapgit_ortec_mcp=>ty_delete_tag_request
    RETURNING
      VALUE(rs_result) TYPE zif_abapgit_ortec_mcp=>ty_delete_tag_response
    RAISING
      zcx_abapgit_ortec_mcp
      zcx_abapgit_exception.

ENDINTERFACE.
