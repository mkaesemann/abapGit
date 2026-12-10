CLASS ltcl_version DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    METHODS display_version_format FOR TESTING.
    METHODS keeps_upstream_version_intact FOR TESTING.

ENDCLASS.


CLASS ltcl_version IMPLEMENTATION.

  METHOD display_version_format.
    " <upstream major.minor.patch>+ortec.<ortec major.minor.patch>
    cl_abap_unit_assert=>assert_true(
      boolc( matches( val   = zcl_abapgit_ortec_version=>get_display_version( )
                      regex = '^\d{1,3}\.\d{1,3}\.\d{1,3}\+ortec\.\d{1,3}\.\d{1,3}\.\d{1,3}$' ) ) ).
  ENDMETHOD.

  METHOD keeps_upstream_version_intact.
    " The upstream constant must stay a pure upstream version: abapGit parses it
    " (news, version compatibility) and it must not carry the ORTEC suffix.
    cl_abap_unit_assert=>assert_false( boolc( zif_abapgit_version=>c_abap_version CS 'ortec' ) ).
    cl_abap_unit_assert=>assert_equals(
      exp = |{ zif_abapgit_version=>c_abap_version }+ortec.{ zcl_abapgit_ortec_version=>c_ortec_version }|
      act = zcl_abapgit_ortec_version=>get_display_version( ) ).
  ENDMETHOD.

ENDCLASS.
