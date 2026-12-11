"! <p class="shorttext synchronized">ORTEC abapGit extension version</p>
"! Version of the ORTEC extensions on top of the standard (community) abapGit.
"! The displayed version is built as &lt;upstream version&gt;+ortec.&lt;extension version&gt;,
"! e.g. 1.134.0+ortec.1.0.0. The upstream part is taken from
"! ZIF_ABAPGIT_VERSION=&gt;C_ABAP_VERSION, which is intentionally left unchanged
"! because abapGit parses it (news, version checks). Only C_ORTEC_VERSION is
"! maintained by ORTEC: raise it with every ORTEC release (semantic versioning).
CLASS zcl_abapgit_ortec_version DEFINITION
  PUBLIC FINAL
  CREATE PRIVATE.

  PUBLIC SECTION.
    "! ORTEC extension version (major.minor.patch), independent of the upstream version.
    CONSTANTS c_ortec_version TYPE string VALUE '1.0.4' ##NO_TEXT.

    "! Version for display, e.g. 1.134.0+ortec.1.0.0
    CLASS-METHODS get_display_version
      RETURNING VALUE(rv_version) TYPE string.
ENDCLASS.



CLASS zcl_abapgit_ortec_version IMPLEMENTATION.

  METHOD get_display_version.
    rv_version = |{ zif_abapgit_version=>c_abap_version }+ortec.{ c_ortec_version }|.
  ENDMETHOD.

ENDCLASS.

