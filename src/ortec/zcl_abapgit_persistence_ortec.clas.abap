CLASS zcl_abapgit_persistence_ortec DEFINITION
  PUBLIC
  CREATE PRIVATE.

  PUBLIC SECTION.
    TYPES:
      BEGIN OF ty_user_settings,
        use_user_branch TYPE abap_bool,
      END OF ty_user_settings.

    CONSTANTS c_type_ortec TYPE zif_abapgit_persistence=>ty_type VALUE 'ORTEC' ##NO_TEXT.
    CONSTANTS c_shared_repo_config TYPE zif_abapgit_persistence=>ty_value VALUE '#REPO_CONFIG' ##NO_TEXT.

    CLASS-METHODS get_instance
      IMPORTING iv_user        TYPE sy-uname DEFAULT sy-uname
      RETURNING VALUE(ri_user) TYPE REF TO zcl_abapgit_persistence_ortec
      RAISING   zcx_abapgit_exception.

    METHODS constructor
      IMPORTING iv_user TYPE sy-uname DEFAULT sy-uname
      RAISING   zcx_abapgit_exception.

    METHODS get_repo_user_branch
      IMPORTING iv_url           TYPE zif_abapgit_persistence=>ty_repo-url
      RETURNING VALUE(rv_branch) TYPE string
      RAISING   zcx_abapgit_exception.

    METHODS set_repo_user_branch
      IMPORTING iv_url    TYPE zif_abapgit_persistence=>ty_repo-url
                iv_branch TYPE string
      RAISING   zcx_abapgit_exception.

    "! SAP users whose user-specific branch of the repository is the given branch.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_branch |
    "! Full branch name (refs/heads/...).
    "! @parameter rt_users |
    "! User names, sorted.
    CLASS-METHODS get_user_branch_users
      IMPORTING iv_url          TYPE zif_abapgit_persistence=>ty_repo-url
                iv_branch       TYPE string
      RETURNING VALUE(rt_users) TYPE string_table
      RAISING   zcx_abapgit_exception.

    "! Moves the user-specific branches of all users from one branch of the repository to another,
    "! e.g. after a branch was renamed or deleted.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_branch |
    "! Full name of the old branch.
    "! @parameter iv_new_branch |
    "! Full name of the new branch; initial removes the user-specific branch (the user works on the repository branch).
    "! @parameter rv_count |
    "! Number of changed users.
    CLASS-METHODS move_user_branches
      IMPORTING iv_url          TYPE zif_abapgit_persistence=>ty_repo-url
                iv_branch       TYPE string
                iv_new_branch   TYPE string
      RETURNING VALUE(rv_count) TYPE i
      RAISING   zcx_abapgit_exception.

    "! Reads the repository-shared cache usage flag. Missing entries are
    "! normalized to ABAP_FALSE.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter rv_use_cache |
    "! ABAP_TRUE when cache usage is enabled for the repository.
    METHODS get_repo_use_cache
      IMPORTING iv_url                TYPE zif_abapgit_persistence=>ty_repo-url
      RETURNING VALUE(rv_use_cache)   TYPE abap_bool
      RAISING   zcx_abapgit_exception.

    "! Persists the repository-shared cache usage flag.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_use_cache |
    "! Requested cache usage flag.
    METHODS set_repo_use_cache
      IMPORTING iv_url       TYPE zif_abapgit_persistence=>ty_repo-url
                iv_use_cache TYPE csequence
      RAISING   zcx_abapgit_exception.

    "! Reads the repository-shared ORTEC adaptive batch serialization flag.
    "! Missing entries are normalized to ABAP_FALSE.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter rv_use_serial_batch |
    "! ABAP_TRUE when adaptive batch serialization is enabled for the repository.
    METHODS get_repo_use_serial_batch
      IMPORTING iv_url                     TYPE zif_abapgit_persistence=>ty_repo-url
      RETURNING VALUE(rv_use_serial_batch) TYPE abap_bool
      RAISING   zcx_abapgit_exception.

    "! Persists the repository-shared ORTEC adaptive batch serialization flag.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_use_serial_batch |
    "! Requested adaptive batch serialization flag.
    METHODS set_repo_use_serial_batch
      IMPORTING iv_url              TYPE zif_abapgit_persistence=>ty_repo-url
                iv_use_serial_batch TYPE csequence
      RAISING   zcx_abapgit_exception.

    "! Reads the per-repository serialization-statistics flag for the current user.
    "! Missing entries are normalized to ABAP_FALSE.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter rv_use_serial_stats |
    "! ABAP_TRUE when serialization statistics are enabled for the repository.
    METHODS get_repo_use_serial_stats
      IMPORTING iv_url                    TYPE zif_abapgit_persistence=>ty_repo-url
      RETURNING VALUE(rv_use_serial_stats) TYPE abap_bool
      RAISING   zcx_abapgit_exception.

    "! Persists the per-repository serialization-statistics flag for the current user.
    "! The value is normalized to ABAP_TRUE or ABAP_FALSE before save.
    "! @parameter iv_url |
    "! Repository URL.
    "! @parameter iv_use_serial_stats |
    "! Requested serialization-statistics flag.
    METHODS set_repo_use_serial_stats
      IMPORTING iv_url               TYPE zif_abapgit_persistence=>ty_repo-url
                iv_use_serial_stats TYPE csequence
      RAISING   zcx_abapgit_exception.

    METHODS get_settings
      RETURNING VALUE(rs_user_settings) TYPE ty_user_settings
      RAISING   zcx_abapgit_exception.

    METHODS set_settings
      IMPORTING is_user_settings TYPE ty_user_settings
      RAISING   zcx_abapgit_exception.

    "! Reads the number of files per page of the stage list chosen by the user.
    "! @parameter rv_page_size |
    "! 0 when nothing was chosen, -1 for all files, -2 for the "List Size" setting,
    "! otherwise the number of files.
    METHODS get_stage_page_size
      RETURNING VALUE(rv_page_size) TYPE i.

    "! Persists the number of files per page of the stage list for the user.
    "! @parameter iv_page_size |
    "! Same values as returned by GET_STAGE_PAGE_SIZE.
    METHODS set_stage_page_size
      IMPORTING iv_page_size TYPE i
      RAISING   zcx_abapgit_exception.

    METHODS get_db_explanation
      IMPORTING is_data        TYPE zif_abapgit_persistence=>ty_content
      CHANGING  cv_descr       TYPE string
                cs_explanation TYPE any.

  PROTECTED SECTION.

  PRIVATE SECTION.
    TYPES:
      BEGIN OF ty_repo_config,
        url              TYPE zif_abapgit_persistence=>ty_repo-url,
        user_branch      TYPE string,
        use_cache        TYPE abap_bool,
        use_serial_batch TYPE abap_bool,
        use_serial_stats TYPE abap_bool,
      END OF ty_repo_config.
    TYPES ty_repo_configs TYPE STANDARD TABLE OF ty_repo_config WITH DEFAULT KEY.
    TYPES:
      BEGIN OF ty_shared_repo_config,
        url              TYPE zif_abapgit_persistence=>ty_repo-url,
        use_cache        TYPE abap_bool,
        use_serial_batch TYPE abap_bool,
      END OF ty_shared_repo_config.
    TYPES ty_shared_repo_configs TYPE STANDARD TABLE OF ty_shared_repo_config WITH DEFAULT KEY.
    TYPES:
      BEGIN OF ty_user,
        repo_config     TYPE ty_repo_configs,
        settings        TYPE ty_user_settings,
        stage_page_size TYPE i,
      END OF ty_user.

    DATA mv_user TYPE sy-uname.
    DATA ms_user TYPE ty_user.

    CLASS-DATA gi_current_user TYPE REF TO zcl_abapgit_persistence_ortec.

    METHODS from_xml
      IMPORTING iv_xml         TYPE string
      RETURNING VALUE(rs_user) TYPE ty_user
      RAISING   zcx_abapgit_exception.

    METHODS read
      RAISING zcx_abapgit_exception.

    METHODS read_repo_config
      IMPORTING iv_url                TYPE zif_abapgit_persistence=>ty_repo-url
      RETURNING VALUE(rs_repo_config) TYPE ty_repo_config
      RAISING   zcx_abapgit_exception.

    METHODS read_shared_repo_configs
      RETURNING VALUE(rt_repo_configs) TYPE ty_shared_repo_configs
      RAISING   zcx_abapgit_exception.

    METHODS to_xml
      IMPORTING is_user       TYPE ty_user
      RETURNING VALUE(rv_xml) TYPE string.

    METHODS update
      RAISING zcx_abapgit_exception.

    METHODS update_repo_config
      IMPORTING iv_url         TYPE zif_abapgit_persistence=>ty_repo-url
                is_repo_config TYPE ty_repo_config
      RAISING   zcx_abapgit_exception.

    METHODS update_shared_repo_configs
      IMPORTING it_repo_configs TYPE ty_shared_repo_configs
      RAISING   zcx_abapgit_exception.

ENDCLASS.



CLASS ZCL_ABAPGIT_PERSISTENCE_ORTEC IMPLEMENTATION.


  METHOD constructor.
    mv_user = iv_user.
    read( ).
  ENDMETHOD.


  METHOD from_xml.

    DATA lv_xml TYPE string.

    lv_xml = iv_xml.

    " fix downward compatibility
    REPLACE ALL OCCURRENCES OF '<_--28C_TYPE_USER_--29>' IN lv_xml WITH '<USER>'.
    REPLACE ALL OCCURRENCES OF '</_--28C_TYPE_USER_--29>' IN lv_xml WITH '</USER>'.

    CALL TRANSFORMATION id
         OPTIONS value_handling = 'accept_data_loss'
         SOURCE XML lv_xml
         RESULT user = rs_user.

  ENDMETHOD.


  METHOD get_instance.

    IF iv_user = sy-uname ##USER_OK.
      IF gi_current_user IS NOT BOUND.
        gi_current_user = NEW zcl_abapgit_persistence_ortec( ).
      ENDIF.
      ri_user = gi_current_user.
    ELSE.
      ri_user = NEW zcl_abapgit_persistence_ortec( iv_user = iv_user ).
    ENDIF.

  ENDMETHOD.


  METHOD read.

    DATA lv_xml TYPE string.

    TRY.
        lv_xml = zcl_abapgit_persistence_db=>get_instance( )->read(
                     iv_type  = c_type_ortec
                     iv_value = mv_user ).
      CATCH zcx_abapgit_not_found.
        RETURN.
    ENDTRY.

    ms_user = from_xml(
                  lv_xml ).

  ENDMETHOD.


  METHOD read_repo_config.
    DATA lv_url TYPE string.

    lv_url = to_lower(
                 iv_url ).
    READ TABLE ms_user-repo_config INTO rs_repo_config WITH KEY url = lv_url.
  ENDMETHOD.

  METHOD read_shared_repo_configs.

    DATA lv_xml TYPE string.

    TRY.
        lv_xml = zcl_abapgit_persistence_db=>get_instance( )->read(
                     iv_type  = c_type_ortec
                     iv_value = c_shared_repo_config ).
      CATCH zcx_abapgit_not_found.
        RETURN.
    ENDTRY.

    CALL TRANSFORMATION id
         OPTIONS value_handling = 'accept_data_loss'
         SOURCE XML lv_xml
         RESULT repo_config = rt_repo_configs.

  ENDMETHOD.


  METHOD to_xml.
    CALL TRANSFORMATION id
         SOURCE user = is_user
         RESULT XML rv_xml.
  ENDMETHOD.


  METHOD update.

    DATA lv_xml TYPE string.

    lv_xml = to_xml(
                 ms_user ).

    zcl_abapgit_persistence_db=>get_instance( )->modify(
        iv_type  = c_type_ortec
        iv_value = mv_user
        iv_data  = lv_xml ).

    COMMIT WORK AND WAIT.

  ENDMETHOD.


  METHOD update_repo_config.

    DATA lv_key TYPE string.

    FIELD-SYMBOLS <ls_repo_config> TYPE ty_repo_config.

    lv_key = to_lower(
                 iv_url ).

    READ TABLE ms_user-repo_config ASSIGNING <ls_repo_config> WITH KEY url = lv_key.
    IF sy-subrc IS NOT INITIAL.
      APPEND INITIAL LINE TO ms_user-repo_config ASSIGNING <ls_repo_config>.
    ENDIF.
    <ls_repo_config>     = is_repo_config.
    <ls_repo_config>-url = lv_key.

    update( ).

  ENDMETHOD.

  METHOD update_shared_repo_configs.

    DATA lv_xml TYPE string.

    CALL TRANSFORMATION id
         SOURCE repo_config = it_repo_configs
         RESULT XML lv_xml.

    zcl_abapgit_persistence_db=>get_instance( )->modify(
        iv_type  = c_type_ortec
        iv_value = c_shared_repo_config
        iv_data  = lv_xml ).

    COMMIT WORK AND WAIT.

  ENDMETHOD.


  METHOD get_repo_user_branch.

    rv_branch = read_repo_config(
                    iv_url )-user_branch.

  ENDMETHOD.


  METHOD set_repo_user_branch.

    DATA ls_repo_config TYPE ty_repo_config.

    ls_repo_config = read_repo_config(
                         iv_url ).
    ls_repo_config-user_branch = iv_branch.
    update_repo_config(
        iv_url         = iv_url
        is_repo_config = ls_repo_config ).

  ENDMETHOD.


  METHOD get_user_branch_users.

    DATA lt_content TYPE zif_abapgit_persistence=>ty_contents.
    DATA ls_content LIKE LINE OF lt_content.
    DATA lo_user    TYPE REF TO zcl_abapgit_persistence_ortec.
    DATA lv_user    TYPE sy-uname.

    IF iv_branch IS INITIAL.
      RETURN.
    ENDIF.

    lt_content = zcl_abapgit_persistence_db=>get_instance( )->list_by_type( c_type_ortec ).
    LOOP AT lt_content INTO ls_content WHERE value <> c_shared_repo_config.
      lv_user = ls_content-value.
      TRY.
          lo_user = NEW #( iv_user = lv_user ).
          IF lo_user->get_repo_user_branch( iv_url ) = iv_branch.
            APPEND |{ lv_user }| TO rt_users.
          ENDIF.
        CATCH cx_root ##CATCH_ALL ##NO_HANDLER.
          " A record that is no user record cannot hold a user-specific branch
      ENDTRY.
    ENDLOOP.

    SORT rt_users.

  ENDMETHOD.


  METHOD move_user_branches.

    DATA lt_users TYPE string_table.
    DATA lv_user  TYPE string.
    DATA lo_user  TYPE REF TO zcl_abapgit_persistence_ortec.

    lt_users = get_user_branch_users( iv_url    = iv_url
                                      iv_branch = iv_branch ).
    LOOP AT lt_users INTO lv_user.
      lo_user = NEW #( iv_user = CONV #( lv_user ) ).
      lo_user->set_repo_user_branch( iv_url    = iv_url
                                     iv_branch = iv_new_branch ).
      rv_count = rv_count + 1.
    ENDLOOP.

    IF rv_count > 0.
      " The cached instance of the current user may still hold the old branch
      CLEAR gi_current_user.
    ENDIF.

  ENDMETHOD.


  METHOD get_repo_use_cache.

    DATA lv_url TYPE zif_abapgit_persistence=>ty_repo-url.

    lv_url = to_lower( iv_url ).
    READ TABLE read_shared_repo_configs( ) INTO DATA(ls_repo_config)
      WITH KEY url = lv_url.
    IF sy-subrc = 0.
      rv_use_cache = SWITCH #( ls_repo_config-use_cache
                               WHEN abap_true THEN abap_true
                               ELSE abap_false ).
    ENDIF.

  ENDMETHOD.


  METHOD set_repo_use_cache.

    DATA lo_db TYPE REF TO zcl_abapgit_persistence_db.
    DATA lv_url TYPE zif_abapgit_persistence=>ty_repo-url.
    DATA lt_repo_configs TYPE ty_shared_repo_configs.

    lv_url = to_lower( iv_url ).
    lo_db = zcl_abapgit_persistence_db=>get_instance( ).
    lo_db->lock(
      iv_type  = c_type_ortec
      iv_value = c_shared_repo_config ).

    lt_repo_configs = read_shared_repo_configs( ).
    READ TABLE lt_repo_configs ASSIGNING FIELD-SYMBOL(<ls_repo_config>)
      WITH KEY url = lv_url.
    IF sy-subrc <> 0.
      APPEND INITIAL LINE TO lt_repo_configs ASSIGNING <ls_repo_config>.
      <ls_repo_config>-url = lv_url.
    ENDIF.
    <ls_repo_config>-use_cache = SWITCH #( iv_use_cache
                                            WHEN abap_true THEN abap_true
                                            ELSE abap_false ).

    update_shared_repo_configs( lt_repo_configs ).

  ENDMETHOD.


  METHOD get_repo_use_serial_batch.

    DATA lv_url TYPE zif_abapgit_persistence=>ty_repo-url.

    lv_url = to_lower( iv_url ).
    READ TABLE read_shared_repo_configs( ) INTO DATA(ls_repo_config)
      WITH KEY url = lv_url.
    IF sy-subrc = 0.
      rv_use_serial_batch = SWITCH #( ls_repo_config-use_serial_batch
                                      WHEN abap_true THEN abap_true
                                      ELSE abap_false ).
    ENDIF.

  ENDMETHOD.


  METHOD set_repo_use_serial_batch.

    DATA lo_db TYPE REF TO zcl_abapgit_persistence_db.
    DATA lv_url TYPE zif_abapgit_persistence=>ty_repo-url.
    DATA lt_repo_configs TYPE ty_shared_repo_configs.

    lv_url = to_lower( iv_url ).
    lo_db = zcl_abapgit_persistence_db=>get_instance( ).
    lo_db->lock(
      iv_type  = c_type_ortec
      iv_value = c_shared_repo_config ).

    lt_repo_configs = read_shared_repo_configs( ).
    READ TABLE lt_repo_configs ASSIGNING FIELD-SYMBOL(<ls_repo_config>)
      WITH KEY url = lv_url.
    IF sy-subrc <> 0.
      APPEND INITIAL LINE TO lt_repo_configs ASSIGNING <ls_repo_config>.
      <ls_repo_config>-url = lv_url.
    ENDIF.
    <ls_repo_config>-use_serial_batch = SWITCH #( iv_use_serial_batch
                                                   WHEN abap_true THEN abap_true
                                                   ELSE abap_false ).

    update_shared_repo_configs( lt_repo_configs ).

  ENDMETHOD.


  METHOD get_repo_use_serial_stats.

    rv_use_serial_stats = SWITCH #( read_repo_config( iv_url )-use_serial_stats
                                    WHEN abap_true
                                    THEN abap_true
                                    ELSE abap_false ).

  ENDMETHOD.


  METHOD set_repo_use_serial_stats.

    DATA ls_repo_config TYPE ty_repo_config.

    ls_repo_config = read_repo_config( iv_url ).
    ls_repo_config-use_serial_stats = SWITCH #( iv_use_serial_stats
                                                WHEN abap_true
                                                THEN abap_true
                                                ELSE abap_false ).
    update_repo_config(
        iv_url         = iv_url
        is_repo_config = ls_repo_config ).

  ENDMETHOD.


  METHOD get_settings.

    rs_user_settings = ms_user-settings.

  ENDMETHOD.


  METHOD set_settings.

    ms_user-settings = is_user_settings.
    update( ).

  ENDMETHOD.


  METHOD get_stage_page_size.

    rv_page_size = ms_user-stage_page_size.

  ENDMETHOD.


  METHOD set_stage_page_size.

    ms_user-stage_page_size = iv_page_size.
    update( ).

  ENDMETHOD.


  METHOD get_db_explanation.

    cv_descr = 'ORTEC User Settings'.

    ASSIGN COMPONENT 'VALUE' OF STRUCTURE cs_explanation
           TO FIELD-SYMBOL(<value>).
    IF sy-subrc = 0.
       <value> = zcl_abapgit_env_factory=>get_user_record( )->get_name( is_data-value ).
    ENDIF.

  ENDMETHOD.
ENDCLASS.
