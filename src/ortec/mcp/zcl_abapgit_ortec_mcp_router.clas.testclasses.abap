"! Test double of the use-case layer: records the parsed requests and raises on demand
CLASS ltd_service DEFINITION FINAL FOR TESTING.

  PUBLIC SECTION.

    INTERFACES zif_abapgit_ortec_mcp_service.

    DATA mv_called TYPE string.
    DATA mv_key TYPE string.
    DATA mv_package TYPE string.
    DATA mv_name TYPE string.
    DATA mv_user TYPE string.
    DATA mv_flag TYPE abap_bool.
    DATA mv_context TYPE i.
    DATA ms_checkout TYPE zif_abapgit_ortec_mcp=>ty_checkout_request.
    DATA ms_branch TYPE zif_abapgit_ortec_mcp=>ty_branch_request.
    DATA ms_status TYPE zif_abapgit_ortec_mcp=>ty_status_request.
    DATA ms_diff TYPE zif_abapgit_ortec_mcp=>ty_diff_request.
    DATA ms_stage TYPE zif_abapgit_ortec_mcp=>ty_stage_request.
    DATA ms_patch TYPE zif_abapgit_ortec_mcp=>ty_patch_request.
    DATA ms_unstage TYPE zif_abapgit_ortec_mcp=>ty_unstage_request.
    DATA ms_commit TYPE zif_abapgit_ortec_mcp=>ty_commit_request.
    DATA ms_delete TYPE zif_abapgit_ortec_mcp=>ty_delete_branch_request.
    DATA ms_rename TYPE zif_abapgit_ortec_mcp=>ty_rename_branch_request.
    DATA ms_tag TYPE zif_abapgit_ortec_mcp=>ty_tag_request.
    DATA ms_delete_tag TYPE zif_abapgit_ortec_mcp=>ty_delete_tag_request.

    " Failure to simulate on the next call
    DATA mv_api_status TYPE i.
    DATA mv_api_code TYPE string.
    DATA mt_api_details TYPE zcx_abapgit_ortec_mcp=>ty_details.
    DATA mv_abapgit_text TYPE string.
    DATA mv_dump TYPE abap_bool.

  PRIVATE SECTION.

    METHODS fail
      RAISING
        zcx_abapgit_ortec_mcp
        zcx_abapgit_exception.
ENDCLASS.


CLASS ltd_service IMPLEMENTATION.

  METHOD fail.
    DATA lv_zero TYPE i.
    DATA lv_result TYPE i.

    IF mv_api_code IS NOT INITIAL.
      zcx_abapgit_ortec_mcp=>raise( iv_status  = mv_api_status
                                    iv_code    = mv_api_code
                                    iv_text    = `simulated`
                                    it_details = mt_api_details ).
    ENDIF.
    IF mv_abapgit_text IS NOT INITIAL.
      zcx_abapgit_exception=>raise( mv_abapgit_text ).
    ENDIF.
    IF mv_dump = abap_true.
      lv_result = 1 / lv_zero.
    ENDIF.
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~get_info.
    mv_called = `get_info`.
    fail( ).
    rs_info-api_version = zif_abapgit_ortec_mcp=>c_api_version.
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~list_repos.
    mv_called  = `list_repos`.
    mv_package = iv_package.
    mv_name    = iv_name.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~get_repo.
    mv_called = `get_repo`.
    mv_key    = iv_key.
    mv_flag   = iv_remote.
    fail( ).
    rs_repo-key = iv_key.
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~list_branches.
    mv_called = `list_branches`.
    mv_key    = iv_key.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~checkout.
    mv_called   = `checkout`.
    mv_key      = iv_key.
    ms_checkout = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~create_branch.
    mv_called = `create_branch`.
    mv_key    = iv_key.
    ms_branch = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~list_transports.
    mv_called = `list_transports`.
    mv_user   = iv_user.
    mv_flag   = iv_include_released_tasks.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~status.
    mv_called = `status`.
    mv_key    = iv_key.
    ms_status = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~diff.
    mv_called = `diff`.
    mv_key    = iv_key.
    ms_diff   = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~stage.
    mv_called = `stage`.
    mv_key    = iv_key.
    ms_stage  = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~stage_patch.
    mv_called = `stage_patch`.
    mv_key    = iv_key.
    ms_patch  = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~unstage.
    mv_called  = `unstage`.
    mv_key     = iv_key.
    ms_unstage = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~get_index.
    mv_called  = `get_index`.
    mv_key     = iv_key.
    mv_flag    = iv_diff.
    mv_context = iv_context.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~commit_proposal.
    mv_called = `commit_proposal`.
    mv_key    = iv_key.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~commit.
    mv_called = `commit`.
    mv_key    = iv_key.
    ms_commit = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~delete_branch.
    mv_called = `delete_branch`.
    mv_key    = iv_key.
    ms_delete = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~rename_branch.
    mv_called = `rename_branch`.
    mv_key    = iv_key.
    ms_rename = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~list_tags.
    mv_called = `list_tags`.
    mv_key    = iv_key.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~create_tag.
    mv_called = `create_tag`.
    mv_key    = iv_key.
    ms_tag    = is_request.
    fail( ).
  ENDMETHOD.

  METHOD zif_abapgit_ortec_mcp_service~delete_tag.
    mv_called     = `delete_tag`.
    mv_key        = iv_key.
    ms_delete_tag = is_request.
    fail( ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_router DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.

    CONSTANTS c_repo TYPE string VALUE `/v1/repos/000000000042`.

    DATA mo_service TYPE REF TO ltd_service.
    DATA mo_cut TYPE REF TO zcl_abapgit_ortec_mcp_router.

    METHODS setup.

    METHODS get
      IMPORTING
        !iv_path           TYPE string
        !iv_query          TYPE string OPTIONAL
      RETURNING
        VALUE(rs_response) TYPE zcl_abapgit_ortec_mcp_router=>ty_response.
    METHODS post
      IMPORTING
        !iv_path           TYPE string
        !iv_body           TYPE string
      RETURNING
        VALUE(rs_response) TYPE zcl_abapgit_ortec_mcp_router=>ty_response.
    METHODS assert_error
      IMPORTING
        !is_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response
        !iv_status   TYPE i
        !iv_code     TYPE string.

    METHODS info_writes_every_key FOR TESTING.
    METHODS unknown_path_is_404 FOR TESTING.
    METHODS wrong_method_is_405 FOR TESTING.
    METHODS post_needs_csrf_headers FOR TESTING.
    METHODS invalid_json_is_400 FOR TESTING.
    METHODS status_defaults FOR TESTING.
    METHODS diff_defaults FOR TESTING.
    METHODS stage_patch_context FOR TESTING.
    METHODS branches_get_and_post FOR TESTING.
    METHODS branch_delete_and_rename FOR TESTING.
    METHODS tags_get_post_and_delete FOR TESTING.
    METHODS commit_defaults FOR TESTING.
    METHODS stage_scope_and_unknown_keys FOR TESTING.
    METHODS checkout_and_unstage FOR TESTING.
    METHODS query_parameters FOR TESTING.
    METHODS invalid_query_integer FOR TESTING.
    METHODS api_error_body FOR TESTING.
    METHODS git_auth_error_is_401 FOR TESTING.
    METHODS git_forbidden_is_403 FOR TESTING.
    METHODS git_redirect_is_422 FOR TESTING.
    METHODS abapgit_error_is_422 FOR TESTING.
    METHODS dump_is_500 FOR TESTING.
ENDCLASS.


CLASS ltcl_router IMPLEMENTATION.

  METHOD setup.
    mo_service = NEW #( ).
    mo_cut = NEW #( mo_service ).
  ENDMETHOD.

  METHOD get.
    DATA ls_request TYPE zcl_abapgit_ortec_mcp_router=>ty_request.
    DATA lt_pairs   TYPE string_table.
    DATA lv_pair    TYPE string.
    DATA ls_field   LIKE LINE OF ls_request-query.

    ls_request-method = `GET`.
    ls_request-path   = iv_path.
    SPLIT iv_query AT '&' INTO TABLE lt_pairs.
    LOOP AT lt_pairs INTO lv_pair WHERE table_line IS NOT INITIAL.
      SPLIT lv_pair AT '=' INTO ls_field-name ls_field-value.
      APPEND ls_field TO ls_request-query.
    ENDLOOP.
    rs_response = mo_cut->handle( ls_request ).
  ENDMETHOD.

  METHOD post.
    DATA ls_request TYPE zcl_abapgit_ortec_mcp_router=>ty_request.

    ls_request-method         = `POST`.
    ls_request-path           = iv_path.
    ls_request-content_type   = `application/json; charset=utf-8`.
    ls_request-requested_with = zcl_abapgit_ortec_mcp_router=>c_requested_with.
    ls_request-body           = iv_body.
    rs_response = mo_cut->handle( ls_request ).
  ENDMETHOD.

  METHOD assert_error.
    cl_abap_unit_assert=>assert_equals( act = is_response-status
                                        exp = iv_status
                                        msg = is_response-body ).
    cl_abap_unit_assert=>assert_char_cp( act = is_response-body
                                         exp = |*"code":"{ iv_code }"*| ).
  ENDMETHOD.

  METHOD info_writes_every_key.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.

    ls_response = get( `/v1/info/` ).

    cl_abap_unit_assert=>assert_equals( act = ls_response-status
                                        exp = 200 ).
    " Every key, empty values and JSON booleans (section 10.2)
    cl_abap_unit_assert=>assert_equals(
      act = ls_response-body
      exp = `{"api_version":"1.2.0","abapgit_version":"","system_id":"","client":"","user":"","language":"",`
         && `"user_branch_active":false}` ).
  ENDMETHOD.

  METHOD unknown_path_is_404.
    assert_error( is_response = get( `/v1/nothing` )
                  iv_status   = 404
                  iv_code     = `not_found` ).
    assert_error( is_response = get( `/v2/info` )
                  iv_status   = 404
                  iv_code     = `not_found` ).
    assert_error( is_response = get( `/v1/repos/1/unknown` )
                  iv_status   = 404
                  iv_code     = `not_found` ).
    assert_error( is_response = get( `/v1/repos/1/index/more` )
                  iv_status   = 404
                  iv_code     = `not_found` ).
    cl_abap_unit_assert=>assert_initial( mo_service->mv_called ).
  ENDMETHOD.

  METHOD wrong_method_is_405.
    assert_error( is_response = post( iv_path = `/v1/info`
                                      iv_body = `{}` )
                  iv_status   = 405
                  iv_code     = `method_not_allowed` ).
    assert_error( is_response = get( |{ c_repo }/status| )
                  iv_status   = 405
                  iv_code     = `method_not_allowed` ).
    assert_error( is_response = get( |{ c_repo }/commit| )
                  iv_status   = 405
                  iv_code     = `method_not_allowed` ).
    cl_abap_unit_assert=>assert_initial( mo_service->mv_called ).
  ENDMETHOD.

  METHOD post_needs_csrf_headers.
    DATA ls_request TYPE zcl_abapgit_ortec_mcp_router=>ty_request.

    ls_request-method       = `POST`.
    ls_request-path         = |{ c_repo }/stage|.
    ls_request-content_type = `application/json`.
    ls_request-body         = `{}`.
    assert_error( is_response = mo_cut->handle( ls_request )
                  iv_status   = 400
                  iv_code     = `csrf_check_failed` ).

    ls_request-content_type   = `text/plain`.
    ls_request-requested_with = zcl_abapgit_ortec_mcp_router=>c_requested_with.
    assert_error( is_response = mo_cut->handle( ls_request )
                  iv_status   = 400
                  iv_code     = `csrf_check_failed` ).

    cl_abap_unit_assert=>assert_initial( mo_service->mv_called ).
  ENDMETHOD.

  METHOD invalid_json_is_400.
    assert_error( is_response = post( iv_path = |{ c_repo }/stage|
                                      iv_body = `{"scope":` )
                  iv_status   = 400
                  iv_code     = `invalid_json` ).
    assert_error( is_response = post( iv_path = |{ c_repo }/stage|
                                      iv_body = `[1]` )
                  iv_status   = 400
                  iv_code     = `invalid_json` ).
    assert_error( is_response = post( iv_path = |{ c_repo }/status|
                                      iv_body = `{"limit":"many"}` )
                  iv_status   = 400
                  iv_code     = `invalid_json` ).
    cl_abap_unit_assert=>assert_initial( mo_service->mv_called ).
  ENDMETHOD.

  METHOD status_defaults.
    post( iv_path = |{ c_repo }/status|
          iv_body = `{"scope":{"type":"mine"}}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `status` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_key
                                        exp = `000000000042` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_status-scope-type
                                        exp = `mine` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_status-limit
                                        exp = 500 ).

    " An explicit 0 is respected (the service normalizes it)
    post( iv_path = |{ c_repo }/status|
          iv_body = `{"scope":{"type":"mine"},"offset":10,"limit":0,"with_changed_by":true}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_status-limit
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_status-offset
                                        exp = 10 ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_status-with_changed_by ).
  ENDMETHOD.

  METHOD diff_defaults.
    post( iv_path = |{ c_repo }/diff|
          iv_body = `{"scope":{"type":"objects","objects":[{"type":"CLAS","name":"ZCL_X"}]}}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_diff-context
                                        exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_diff-max_bytes
                                        exp = 65536 ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_diff-scope-objects[ 1 ]-name
                                        exp = `ZCL_X` ).

    post( iv_path = |{ c_repo }/diff|
          iv_body = `{"scope":{"type":"mine"},"context":0,"max_bytes":1024}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_diff-context
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_diff-max_bytes
                                        exp = 1024 ).
  ENDMETHOD.

  METHOD stage_patch_context.
    DATA ls_patch LIKE LINE OF mo_service->ms_patch-patches.

    post( iv_path = |{ c_repo }/stage-patch|
          iv_body = `{"patches":[`
                 && `{"path":"/src/","filename":"a.abap","local_sha1":"l","remote_sha1":"r","hunks":[1,3]},`
                 && `{"path":"/src/","filename":"b.abap","context":1,"lines":["+4","-2-3"]}]}` ).

    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `stage_patch` ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_service->ms_patch-patches )
                                        exp = 2 ).
    READ TABLE mo_service->ms_patch-patches INTO ls_patch INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_patch-context
                                        exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = ls_patch-local_sha1
                                        exp = `l` ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_patch-hunks )
                                        exp = 2 ).
    READ TABLE mo_service->ms_patch-patches INTO ls_patch INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_patch-context
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_patch-lines
                                        exp = VALUE string_table( ( `+4` ) ( `-2-3` ) ) ).
  ENDMETHOD.

  METHOD branches_get_and_post.
    get( |{ c_repo }/branches| ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `list_branches` ).

    post( iv_path = |{ c_repo }/branches|
          iv_body = `{"name":"feature/x"}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `create_branch` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_branch-name
                                        exp = `feature/x` ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_branch-switch ).
    cl_abap_unit_assert=>assert_false( mo_service->ms_branch-shared ).

    post( iv_path = |{ c_repo }/branches|
          iv_body = `{"name":"feature/x","switch":false,"shared":true}` ).
    cl_abap_unit_assert=>assert_false( mo_service->ms_branch-switch ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_branch-shared ).
  ENDMETHOD.

  METHOD branch_delete_and_rename.
    post( iv_path = |{ c_repo }/delete-branch|
          iv_body = `{"name":"feature/x","expected_sha1":"abc","force":true}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `delete_branch` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_key
                                        exp = `000000000042` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_delete-name
                                        exp = `feature/x` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_delete-expected_sha1
                                        exp = `abc` ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_delete-force ).

    post( iv_path = |{ c_repo }/rename-branch|
          iv_body = `{"name":"feature/x","new_name":"feature/y"}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `rename_branch` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_rename-new_name
                                        exp = `feature/y` ).

    " Changing a ref needs POST
    assert_error( is_response = get( |{ c_repo }/delete-branch| )
                  iv_status   = 405
                  iv_code     = `method_not_allowed` ).
    assert_error( is_response = get( |{ c_repo }/rename-branch| )
                  iv_status   = 405
                  iv_code     = `method_not_allowed` ).
  ENDMETHOD.

  METHOD tags_get_post_and_delete.
    get( |{ c_repo }/tags| ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `list_tags` ).

    post( iv_path = |{ c_repo }/tags|
          iv_body = `{"name":"v1.0.0","message":"Release","tagger_name":"A","tagger_email":"a@b.c"}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `create_tag` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_tag-name
                                        exp = `v1.0.0` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_tag-message
                                        exp = `Release` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_tag-tagger_email
                                        exp = `a@b.c` ).

    post( iv_path = |{ c_repo }/delete-tag|
          iv_body = `{"name":"v1.0.0","expected_sha1":"abc"}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `delete_tag` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_delete_tag-expected_sha1
                                        exp = `abc` ).
  ENDMETHOD.

  METHOD commit_defaults.
    post( iv_path = |{ c_repo }/commit|
          iv_body = `{"message":"Fix","dry_run":true}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_commit-message
                                        exp = `Fix` ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_commit-append_transport_refs ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_commit-dry_run ).

    post( iv_path = |{ c_repo }/commit|
          iv_body = `{"message":"Fix","append_transport_refs":false}` ).
    cl_abap_unit_assert=>assert_false( mo_service->ms_commit-append_transport_refs ).
    cl_abap_unit_assert=>assert_false( mo_service->ms_commit-dry_run ).
  ENDMETHOD.

  METHOD stage_scope_and_unknown_keys.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.

    ls_response = post( iv_path = |{ c_repo }/stage|
                        iv_body = `{"scope":{"type":"transport","transports":["ES4K900001"],"later":1},"force":true,`
                               && `"unknown":{"a":[1]}}` ).

    cl_abap_unit_assert=>assert_equals( act = ls_response-status
                                        exp = 200 ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_stage-scope-transports
                                        exp = VALUE string_table( ( `ES4K900001` ) ) ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_stage-force ).
    " Empty arrays are written (section 10.2)
    cl_abap_unit_assert=>assert_equals( act = ls_response-body
                                        exp = `{"staged":[],"skipped":[]}` ).
  ENDMETHOD.

  METHOD checkout_and_unstage.
    post( iv_path = |{ c_repo }/checkout|
          iv_body = `{"branch":"main","shared":true}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->ms_checkout-branch
                                        exp = `main` ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_checkout-shared ).

    post( iv_path = |{ c_repo }/unstage|
          iv_body = `{"all":true}` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `unstage` ).
    cl_abap_unit_assert=>assert_true( mo_service->ms_unstage-all ).

    get( |{ c_repo }/commit-proposal| ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `commit_proposal` ).
  ENDMETHOD.

  METHOD query_parameters.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.

    ls_response = get( iv_path  = c_repo
                       iv_query = `remote=true&sap-client=200` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_called
                                        exp = `get_repo` ).
    cl_abap_unit_assert=>assert_true( mo_service->mv_flag ).
    cl_abap_unit_assert=>assert_char_cp( act = ls_response-body
                                         exp = `{"key":"000000000042",*"head_sha1":""}` ).

    get( iv_path  = |{ c_repo }/index|
         iv_query = `diff=true&context=5` ).
    cl_abap_unit_assert=>assert_true( mo_service->mv_flag ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_context
                                        exp = 5 ).

    get( |{ c_repo }/index| ).
    cl_abap_unit_assert=>assert_false( mo_service->mv_flag ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_context
                                        exp = 3 ).

    get( iv_path  = `/v1/repos`
         iv_query = `package=ZPKG&name=test` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_package
                                        exp = `ZPKG` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_name
                                        exp = `test` ).

    get( iv_path  = `/v1/transports`
         iv_query = `USER=dev1&include_released_tasks=X` ).
    cl_abap_unit_assert=>assert_equals( act = mo_service->mv_user
                                        exp = `dev1` ).
    cl_abap_unit_assert=>assert_true( mo_service->mv_flag ).
  ENDMETHOD.

  METHOD invalid_query_integer.
    assert_error( is_response = get( iv_path  = |{ c_repo }/index|
                                     iv_query = `diff=true&context=abc` )
                  iv_status   = 400
                  iv_code     = `bad_request` ).
  ENDMETHOD.

  METHOD api_error_body.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.

    mo_service->mv_api_status  = 409.
    mo_service->mv_api_code    = `remote_changed`.
    mo_service->mt_api_details = VALUE #( ( path = `/src/` filename = `a.abap` reason = `r` ) ).

    ls_response = post( iv_path = |{ c_repo }/commit|
                        iv_body = `{"message":"m"}` ).

    cl_abap_unit_assert=>assert_equals( act = ls_response-status
                                        exp = 409 ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_response-body
      exp = `{"error":{"status":409,"code":"remote_changed","message":"simulated",`
         && `"details":[{"path":"/src/","filename":"a.abap","reason":"r"}]}}` ).
  ENDMETHOD.

  METHOD git_auth_error_is_401.
    mo_service->mv_abapgit_text = `Unauthorized access. Check your credentials`.
    assert_error( is_response = get( |{ c_repo }/branches| )
                  iv_status   = 401
                  iv_code     = `git_auth_failed` ).
  ENDMETHOD.

  METHOD git_forbidden_is_403.
    mo_service->mv_abapgit_text = `Access to resource forbidden (HTTP 403)`.
    assert_error( is_response = post( iv_path = |{ c_repo }/commit|
                                      iv_body = `{"message":"m"}` )
                  iv_status   = 403
                  iv_code     = `git_forbidden` ).
  ENDMETHOD.

  METHOD git_redirect_is_422.
    mo_service->mv_abapgit_text = `Resource access temporarily redirected (HTTP 302). Check the URL`.
    assert_error( is_response = get( |{ c_repo }/branches| )
                  iv_status   = 422
                  iv_code     = `git_redirected` ).
  ENDMETHOD.

  METHOD abapgit_error_is_422.
    DATA ls_response TYPE zcl_abapgit_ortec_mcp_router=>ty_response.

    mo_service->mv_abapgit_text = `Commit: Committer email empty`.
    ls_response = post( iv_path = |{ c_repo }/commit|
                        iv_body = `{"message":"m"}` ).
    assert_error( is_response = ls_response
                  iv_status   = 422
                  iv_code     = `abapgit_error` ).
    cl_abap_unit_assert=>assert_char_cp( act = ls_response-body
                                         exp = `*"message":"Commit: Committer email empty"*` ).
  ENDMETHOD.

  METHOD dump_is_500.
    mo_service->mv_dump = abap_true.
    assert_error( is_response = get( `/v1/info` )
                  iv_status   = 500
                  iv_code     = `internal_error` ).
  ENDMETHOD.

ENDCLASS.
