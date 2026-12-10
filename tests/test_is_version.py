''' is_version: which DOIs are a version of a work that has a DOI of its own.

    The DataCite rule knew Janelia's figshare prefix only, so the version of an item
    put on figshare.com itself (10.6084/m9.figshare.34018455.v1) was not a version,
    and a list filtered for versions showed that item twice. Hermetic: the records
    are built here, with no database or network.
'''

import pytest
from doi_common.doi_common import is_version


def _datacite(doi):
    return {'doi': doi, 'publicationYear': 2026, 'publisher': 'figshare',
            'relatedIdentifiers': []}


def _crossref(doi, **relation):
    rec = {'doi': doi, 'DOI': doi}
    if relation:
        rec['relation'] = {key.replace('_', '-'): [{'id-type': 'doi', 'id': '10.1/x'}]
                           for key in relation}
    return rec


@pytest.mark.parametrize('doi', ['10.25378/janelia.12106749.v2',
                                 '10.25378/janelia.c.6677690.v1',
                                 '10.6084/m9.figshare.34018455.v1',
                                 '10.6084/m9.figshare.1234567.v12',
                                 '10.6084/m9.figshare.c.7654321.v3'])
def test_a_figshare_version_is_a_version(doi):
    assert is_version(_datacite(doi))


@pytest.mark.parametrize('doi', ['10.25378/janelia.12106749',
                                 '10.25378/janelia.c.6677690',
                                 '10.6084/m9.figshare.34018455',
                                 '10.6084/m9.figshare.c.7654321'])
def test_a_figshare_item_is_not_a_version(doi):
    assert not is_version(_datacite(doi))


@pytest.mark.parametrize('doi', ['10.24433/co.1234567.v1',     # Code Ocean
                                 '10.5522/04/1234567.v1',      # a university's figshare
                                 '10.5281/zenodo.1234567'])    # Zenodo
def test_other_datacite_dois_are_left_as_they_were(doi):
    # The rule is figshare's two prefixes, not any DOI that ends in a v number: a Code
    # Ocean capsule has no DOI without one, so calling it a version would hide the work.
    assert not is_version(_datacite(doi))


def test_a_crossref_doi_that_ends_in_a_v_number_needs_a_relation():
    assert not is_version(_crossref('10.26434/chemrxiv.1234567.v1'))
    assert is_version(_crossref('10.26434/chemrxiv.1234567.v1', is_version_of=True))


def test_the_crossref_rules():
    # An eLife version ends in a number and says what it is a version of
    assert is_version(_crossref('10.7554/elife.98405.2', is_version_of=True))
    assert not is_version(_crossref('10.7554/elife.98405.2'))
    assert not is_version(_crossref('10.7554/elife.98405', is_version_of=True))
    # protocols.io says it the other way around
    assert is_version(_crossref('10.17504/protocols.io.abc123/v2', has_version=True))
    assert not is_version(_crossref('10.17504/protocols.io.abc123/v2', is_version_of=True))
    # Research Square is left out
    assert not is_version(_crossref('10.21203/rs.3.rs-1234567/v1', is_version_of=True))
    # Anything else that says it is a version of something is one
    assert is_version(_crossref('10.1101/2024.01.01.123456', is_version_of=True))
    assert not is_version(_crossref('10.1101/2024.01.01.123456'))
