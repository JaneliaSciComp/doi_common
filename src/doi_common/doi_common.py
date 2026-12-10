''' doi_common.py
    Library of routines for parsing and interpreting DOI/ORCID records.
    Callable read functions:
      acting_user
      add_doi_process
      authorship_gaps
      name_mismatches
      convert_pubmed
      doi_api_url
      get_abstract
      get_acknowledgements
      get_affiliations
      get_author_counts
      get_author_details
      get_author_list
      get_citation
      get_bibtex
      get_citation_count
      get_doi_record
      get_dois_by_author
      get_first_last_author_payload
      get_incoming_citations
      get_incoming_citations_openalex
      get_incoming_citations_pubmed
      get_journal
      get_name_combinations
      get_project_map
      get_projects_from_dois
      get_publishing_date
      get_pubmed_affiliations
      get_single_author_details
      get_supervisory_orgs
      get_title
      highlight_acknowledgments (experimental)
      is_datacite
      is_janelia_author
      is_journal
      is_preprint
      is_version
      short_citation
      single_orcid_lookup
      single_orcid_lookup_name
    Callable write functions:
      add_doi_to_process
      add_orcid
      add_orcid_name
      update_existing_orcid
      update_jrc_fields
      update_jrc_author_from_doi
'''

# pylint: disable=broad-exception-caught,broad-exception-raised,logging-fstring-interpolation,too-many-arguments,too-many-branches,too-many-lines,too-many-positional-arguments,too-many-return-statements,too-many-statements

from datetime import datetime
import getpass
import gzip
import html
import inspect
import io
import json
import logging
import os
import re
import tarfile
import time
import unicodedata
import xml.etree.ElementTree as ET
import pyalex
import requests
import xmltodict
import jrc_common.jrc_common as JRC

OPENALEX_EMAIL = "svirskasr@hhmi.org"
pyalex.config.email = OPENALEX_EMAIL
pyalex.config.api_key = os.environ["OPENALEX_API_KEY"]

# Environment variables Jenkins (and CI runners generally) export into a job.
# Their presence means the run was scheduled, whatever OS account the agent uses
# - a Jenkins agent normally runs as "jenkins" rather than root, so the account
# name on its own is not a reliable signal.
NONINTERACTIVE_ENV = ('JENKINS_URL', 'BUILD_NUMBER', 'BUILD_TAG', 'CI')
# Logins that name a service rather than a person.
SERVICE_ACCOUNTS = {'root', 'jenkins', 'nobody', 'daemon', 'www-data'}

INSENSITIVE = {'locale': 'en', 'strength': 1}

BIOXIV_API = "https://api.biorxiv.org/details/biorxiv/"
CROSSREF_WORKS_URL = "https://api.crossref.org/works/"
DATACITE_BIBLIOGRAPHY_URL = "https://api.datacite.org/text/x-bibliography/"
DATACITE_BIBTEX_URL = "https://api.datacite.org/application/x-bibtex/"
# CSL styles offered for a formatted citation, mapped to the slug doi.org knows.
# Deliberately a fixed set: the resolver rejects an unknown slug with a 406, and
# these are the styles a Janelia author is asked for. Note "vancouver" and the
# CSE styles are NOT served by the resolver; american-medical-association is the
# Vancouver-family stand-in.
CITATION_STYLES = {'apa': 'apa',
                   'ama': 'american-medical-association',
                   'nature': 'nature',
                   'cell': 'cell',
                   'chicago': 'chicago-author-date'}
DIMENSIONS_URL = "https://metrics-api.dimensions.ai/doi/"
DIS_URL = "https://dis.int.janelia.org/"
ELIFE_CC_URL = "https://api.elifesciences.org//metrics/article/"
ELIFE = "https://api.elifesciences.org/articles/"
ELSEVIER_API = "https://api.elsevier.com/content/article/doi/"
JANELIA_ROR = "013sk6x84"
LENS_PATENT_API = "https://api.lens.org/patent/search"
LENS_SCHOLAR_API = "https://api.lens.org/scholarly/search"
OA_LANDING = "https://openalex.org/works?page=1&filter=ids.openalex:"
OA_API = "https://api.openalex.org/works/"
ORCID_LOGO = "https://dis.int.janelia.org/static/images/ORCID-iD_icon_16x16.png"
ORGS_URL = "https://services.hhmi.org/IT/WD-hcm/supervisoryorgs"
PMC_CITING_WORKS = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/elink.fcgi?dbfrom=pubmed" \
                   + f"&linkname=pubmed_pmc_refs&email={OPENALEX_EMAIL}&id="
PMC_XML = "https://www.ncbi.nlm.nih.gov/pmc/oai/oai.cgi?verb=GetRecord&metadataPrefix=pmc" \
          + "&identifier=oai:pubmedcentral.nih.gov:"
PMID_XML = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?db=pubmed" \
           + f"&email={OPENALEX_EMAIL}&id="
PM_CONVERTER_URL = "https://pmc.ncbi.nlm.nih.gov/tools/idconv/api/v1/articles?tool=dis" \
                   + f"&format=json&email={OPENALEX_EMAIL}&idtype="
PLOS_API = "https://journals.plos.org/"
# Polite User-Agent for PLOS full-text downloads
PLOS_HEADERS = {'User-Agent': 'janelia-dis/doi_common'}
# PLOS journal code (the "journal.XXXX" part of the DOI) -> URL slug for the
# article-file endpoint. Unrecognized codes fall back to "plosone".
PLOS_JOURNALS = {'pone': 'plosone', 'pbio': 'plosbiology', 'pcbi': 'ploscompbiol',
                 'pgen': 'plosgenetics', 'pmed': 'plosmedicine', 'pntd': 'plosntds',
                 'ppat': 'plospathogens'}
PUBMED_BASE = "https://pubmed.ncbi.nlm.nih.gov/"
WOS_DOI = "https://api.clarivate.com/apis/wos-starter/v1/documents?db=WOS&limit=1&page=1&q=DO="
SPRINGER_API = "https://api.springernature.com/meta/v2/json"
UNPAYWALL_API = "https://api.unpaywall.org/v2/"
ZENODO_API = "https://zenodo.org/api/records/"
# DataCite prefixes
DC_PREFIX = ['10.15151/', '10.15785/', '10.17615/', '10.17617/', '10.17632/',
             '10.22002/', '10.24433/', '10.25345/', '10.3929/', '10.48324/', '10.48448/',
             '10.5517/', '10.5522/', '10.57736/', '10.60692/', '10.7907/']
# arXiv
ARXIV_API = "https://export.arxiv.org/api/query"
ARXIV_HTML_URL = "https://arxiv.org/html/"
ARXIV_EPRINT_URL = "https://arxiv.org/e-print/"
# Polite User-Agent for arXiv full-text downloads
ARXIV_HEADERS = {'User-Agent': 'janelia-dis/doi_common'}
# LaTeX/HTML patterns for locating an Acknowledg(e)ments section
ACK_TEX_RE = re.compile(r'\\(?:section|subsection|paragraph)\*?\s*\{[^}]*'
                        r'acknowledg[^}]*\}', re.IGNORECASE)
ACK_TEX_ENV_RE = re.compile(r'\\begin\{acknowledg[^}]*\}(.*?)\\end\{acknowledg[^}]*\}',
                            re.IGNORECASE | re.DOTALL)
ACK_TEX_CMD_RE = re.compile(r'\\acknowledg[a-z]*\b', re.IGNORECASE)
ACK_HTML_RE = re.compile(r'<h[1-6][^>]*>\s*(?:<[^>]+>\s*)*[^<]*acknowledg[^<]*</h[1-6]>',
                         re.IGNORECASE)
# Logger
LLOGGER = logging.getLogger(__name__)

# ******************************************************************************
# * Internal functions                                                         *
# ******************************************************************************

def _adjust_given_name(payload, oarec):
    ''' Adjust the given name. If it's made up of initials, we're not going to
        find it in the orcid collection. If OpenAlex has a display name,
        use the first word in the display name as the given name.
        Keyword arguments:
          payload: payload
          oarec: OpenAlex author data
        Returns:
          None
    '''
    if (re.match(r"^[A-Z]\.?$", payload['given']) \
        or re.match(r"^[A-Z]\.? [A-Z]\.?$", payload['given'])) \
       and 'author' in oarec and 'display_name' in oarec['author'] \
       and oarec['author']['display_name']:
        given = oarec['author']['display_name'].split(" ")[0]
        if given != payload['given']:
            payload['given'] = given


def _adjust_payload(payload, row):
    ''' Update author detail with additional attributes
        Keyword arguments:
          payload: data record from author detail
          row: row from orcid collection
        Returns:
          None
    '''
    if not row:
        return
    payload['in_database'] = True
    payload['janelian'] = bool('alumni' not in row)
    if 'affiliations' in row:
        payload['tags'] = row['affiliations']
    if 'alumni' in row:
        payload['alumni'] = True
    payload['orcid'] = row['orcid'] if 'orcid' in row else ''
    if 'employeeId' in row and row['employeeId']:
        payload['validated'] = True
        payload['employeeId'] = row['employeeId']
    for rname in ['group', 'group_code', 'hireDate', 'managed', 'userIdO365', 'workerType']:
        if row.get(rname):
            payload[rname] = row[rname]


def tidy_name(text):
    ''' Clean a name of the incidental marks a publisher's deposit picks up, so
        that it can be compared with the roster.
        Only characters that carry no meaning in a name are touched: runs of
        whitespace are collapsed, zero-width characters dropped, and the
        typographic dashes and quotes a typesetter substitutes are mapped back to
        their ASCII forms. Nothing is removed, so "Brian  P." becomes "Brian P."
        and matches a roster that holds it that way, while "David L.Stern" is
        left alone - inserting a space there would be a guess.
        A collation cannot do this: it weights characters, so it can equate an
        accented letter with a plain one, but a doubled space is an extra
        character and no weighting removes it.
        A value that is not a string is returned untouched - see below.
        Keyword arguments:
          text: name as deposited
        Returns:
          Cleaned name, or the input unchanged if it is not a string
    '''
    if not isinstance(text, str):
        # A roster record holds lists of name variants, and this function is
        # reached with one whenever an orcid document is matched against its own
        # collection (get_single_author_details). Mongo matches an array field
        # against an equal array, so passing it through keeps that working;
        # stringifying it produced "['Marrella']" and matched nothing.
        return text
    text = unicodedata.normalize('NFKC', str(text))
    text = re.sub(r'[\u200b-\u200f\ufeff]', '', text)
    for typographic, plain in (('\u2010', '-'), ('\u2011', '-'), ('\u2012', '-'),
                               ('\u2013', '-'), ('\u2014', '-'), ('\u2018', "'"),
                               ('\u2019', "'"), ('\u02bc', "'")):
        text = text.replace(typographic, plain)
    return re.sub(r'\s+', ' ', text).strip()


def _add_single_author_jrc(payload, coll):
    ''' Update groups and affiliations in author detail
        Keyword arguments:
          payload: data record from author detail
          coll: orcid collection
        Returns:
          None
    '''
    payload['alumni'] = False
    payload['asserted'] = False
    payload['in_database'] = False
    payload['janelian'] = False
    payload['match'] = None
    payload['validated'] = False
    row = None
    if payload.get('affiliations'):
        # This is the "gold standard" for author matching
        for aff in payload['affiliations']:
            if 'Janelia' in aff:
                payload['janelian'] = True
                payload['asserted'] = True
                payload['match'] = 'asserted'
                if not payload.get('match_notes'):
                    payload['match_notes'] = "Assertion match using Crossref/DataCite"
                _adjust_payload(payload, row)
                break
    if payload.get('orcid'):
        try:
            cnt = coll.count_documents({"given": payload['given'], "family": payload['family']},
                                       collation=INSENSITIVE)
            row = coll.find_one({"orcid": payload['orcid']})
        except Exception as err:
            raise err
        if row and not payload.get('match'):
            payload['match'] = 'ORCID'
            if not payload.get('match_notes'):
                payload['match_notes'] = "ORCID match using Crossref/DataCite"
            if cnt > 1:
                payload['duplicate_name'] = True
        _adjust_payload(payload, row)
    if payload.get('family'):
        # Tidied and collated between them these cover what a deposit does to a
        # name without changing it: the collation handles case and accents
        # ("CEDRIC ALLIER", "Pierre-Yves Placais" with a cedilla), tidy_name the
        # incidental marks ("Brian  P." with a doubled space, a U+2010 hyphen).
        # The payload keeps what the publisher wrote, since that is what the
        # author lists display; only the lookup uses the cleaned form.
        given = tidy_name(payload.get('given') or '')
        family = tidy_name(payload['family'])
        try:
            cnt = coll.count_documents({"given": given, "family": family},
                                       collation=INSENSITIVE)
            row = coll.find_one({"given": given, "family": family},
                                collation=INSENSITIVE)
        except Exception as err:
            raise err
        if row and not payload.get('match'):
            payload['match'] = 'name'
            if not payload.get('match_notes'):
                payload['match_notes'] = "Name match using Crossref/DataCite"
            if cnt > 1:
                payload['duplicate_name'] = True
        _adjust_payload(payload, row)


def _augment_payload(oarec, payload):
    ''' Augment the payload with OpenAlex data
        Keyword arguments:
          auth: author data from orcid collection
          oarec: OpenAlex author data
          payload: payload
    '''
    if not oarec:
        return
    # See if we can get an affiliation from OpenAlex
    if ('asserted' not in payload or not payload['asserted']) \
       and ('affiliations' in oarec and oarec['affiliations']):
        for aff in oarec['affiliations']:
            if 'raw_affiliation_string' in aff and 'Janelia' in aff['raw_affiliation_string']:
                payload['affiliations'] = [aff['raw_affiliation_string']]
                payload['asserted'] = True
                payload['match'] = 'asserted'
                payload['match_notes'] = "Upgraded match to asserted using OpenAlex affiliation"
                break
    if 'match' in payload and payload['match'] == 'name' and 'paper_orcid' not in payload \
       and 'author' in oarec and 'orcid' in oarec['author'] and oarec['author']['orcid'] \
       and 'orcid' in payload and payload['orcid'] == oarec['author']['orcid'].split("/")[-1]:
        payload['paper_orcid'] = oarec['author']['orcid'].split("/")[-1]
        payload['orcid'] = payload['paper_orcid']
        payload['match'] = 'ORCID'
        payload['match_notes'] = "Upgraded match to orcid using OpenAlex ORCID"
    # We can't depend on the ORCID from OpenAlex alone. Case in point: 10.1038/s41467-024-48189-1
    # has Andrew Moore (0009-0008-7037-6640) as an author, but lists 0000-0001-8062-1779
    # as the ORCID.


def _arxiv_html_to_text(html):
    ''' Crude HTML-to-text: drop tags and collapse whitespace.
        Keyword arguments:
          html: HTML (or plain) string
        Returns:
          Plain text string
    '''
    if not html:
        return ''
    text = re.sub(r'<br\s*/?>', '\n', html, flags=re.IGNORECASE)
    text = re.sub(r'</p>', '\n', text, flags=re.IGNORECASE)
    text = re.sub(r'<[^>]+>', '', text)
    text = re.sub(r'[ \t]+', ' ', text)
    return text.strip()


def _ack_from_arxiv_html(html):
    ''' Extract the Acknowledgements section body from an arXiv HTML render.
        Keyword arguments:
          html: page HTML
        Returns:
          Acknowledgement text, or None
    '''
    match = ACK_HTML_RE.search(html)
    if not match:
        return None
    tail = html[match.end():]
    stop = re.search(r'<h[1-6][^>]*>|<(?:section|div)[^>]*class="[^"]*ltx_bibliography',
                     tail, re.IGNORECASE)
    body = _arxiv_html_to_text(tail[:stop.start()] if stop else tail)
    return body or None


def _read_arxiv_tex_sources(blob):
    ''' Yield .tex file contents from an arXiv e-print blob (tar.gz or gz).
        Keyword arguments:
          blob: raw bytes of the e-print download
        Returns:
          List of decoded .tex strings
    '''
    texts = []
    try:
        with tarfile.open(fileobj=io.BytesIO(blob), mode='r:*') as tar:
            for member in tar.getmembers():
                if member.isfile() and member.name.lower().endswith('.tex'):
                    fobj = tar.extractfile(member)
                    if fobj:
                        texts.append(fobj.read().decode('utf-8', errors='ignore'))
        return texts
    except (tarfile.TarError, OSError):
        pass
    try:
        texts.append(gzip.decompress(blob).decode('utf-8', errors='ignore'))
    except OSError:
        pass
    return texts


def _arxiv_tex_to_text(body):
    ''' Strip the most common inline LaTeX commands, keeping the prose.
        Keyword arguments:
          body: LaTeX fragment
        Returns:
          Plain text string
    '''
    body = re.sub(r'\\[a-zA-Z]+\*?(\[[^\]]*\])?(\{[^}]*\})?', ' ', body)
    body = re.sub(r'[{}]', '', body)
    return re.sub(r'\s+', ' ', body).strip()


def _ack_from_arxiv_tex(tex):
    ''' Extract the Acknowledgements from a LaTeX string. Handles a sectioning
        heading, a REVTeX/AMS acknowledgments environment, and a bare
        \\acknowledgments command.
        Keyword arguments:
          tex: LaTeX source string
        Returns:
          Acknowledgement text, or None
    '''
    # Strip LaTeX line comments so commented-out template text is not mistaken
    # for real prose.
    tex = re.sub(r'(?<!\\)%.*', '', tex)
    stop_re = (r'\\(?:section|subsection|paragraph|bibliography'
               r'|begin\{thebibliography\}|end\{document\})')
    match = ACK_TEX_RE.search(tex)
    if match:
        tail = tex[match.end():]
        stop = re.search(stop_re, tail)
        body = _arxiv_tex_to_text(tail[:stop.start()] if stop else tail)
        if body:
            return body
    match = ACK_TEX_ENV_RE.search(tex)
    if match:
        body = _arxiv_tex_to_text(match.group(1))
        if body:
            return body
    match = ACK_TEX_CMD_RE.search(tex)
    if match:
        tail = tex[match.end():]
        stop = re.search(stop_re, tail)
        body = _arxiv_tex_to_text(tail[:stop.start()] if stop else tail)
        if body:
            return body
    return None


def _ack_from_arxiv(arxiv_id):
    ''' Extract the Acknowledgements text for an arXiv paper. Tries the HTML
        render first, then the e-print TeX source.
        Keyword arguments:
          arxiv_id: arXiv id (may include a version suffix)
        Returns:
          Acknowledgement text, or None
    '''
    try:
        resp = requests.get(f"{ARXIV_HTML_URL}{arxiv_id}", timeout=30,
                            headers=ARXIV_HEADERS)
        if resp.ok and 'text/html' in resp.headers.get('Content-Type', ''):
            ack = _ack_from_arxiv_html(resp.text)
            time.sleep(0.5)
            if ack:
                return ack
        else:
            time.sleep(0.5)
    except Exception as err:
        LLOGGER.debug(f"arXiv HTML fetch failed for {arxiv_id}: {err}")
    try:
        resp = requests.get(f"{ARXIV_EPRINT_URL}{arxiv_id}", timeout=30,
                            headers=ARXIV_HEADERS)
        resp.raise_for_status()
    except Exception as err:
        LLOGGER.debug(f"arXiv e-print fetch failed for {arxiv_id}: {err}")
        return None
    time.sleep(0.5)
    for tex in _read_arxiv_tex_sources(resp.content):
        ack = _ack_from_arxiv_tex(tex)
        if ack:
            return ack
    return None


def _parse_pmc_ack(edata):
    ''' Parse a PMC <ack> element into one acknowledgement string, recursively
        flattening nested inline text (institutions, italics, cross-refs, etc.) so
        none is dropped, and skipping the section title/label. Handles a single ack
        (dict) or multiple (list).
        Keyword arguments:
          edata: the <ack> element (dict or list) from the PMC JATS
        Returns:
          string of acknowledgements (empty string if none)
    '''
    if isinstance(edata, list):
        return re.sub(r'\s+', ' ', ' '.join(_parse_pmc_ack(e) for e in edata)).strip()
    if not isinstance(edata, dict):
        return _flatten_xml_text(edata).strip()
    # Prefer the <p> paragraphs (skips the "Acknowledgements" title); if there is no
    # <p> (text held in a nested <sec> or inline), fall back to the whole element
    # minus its title/label. Recursive flatten keeps nested inline text a direct
    # '#text' read would drop.
    if edata.get('p'):
        text = _flatten_xml_text(edata['p'])
    else:
        text = ' '.join(_flatten_xml_text(v) for k, v in edata.items()
                        if k not in ('title', 'label') and not k.startswith('@'))
    return re.sub(r'\s+', ' ', text).strip()


def _process_middle_initials(rec):
    ''' Add name combinations for first names in the forms "F. M." or "F."
        with or without the periods.
        Keyword arguments:
          rec: orcid collection record
        Returns:
          None
    '''
    for first in rec['given']:
        if re.search(r"[A-Za-z]\. [A-Za-z]\.$", first):
            continue
        if re.search(r"[A-Za-z]\.[A-Za-z]\.$", first):
            new = first.replace('.', ' ')
            if new not in rec['given']:
                rec['given'].append(new)
        elif re.search(r" [A-Za-z]\.$", first):
            new = first.rstrip('.')
            if new not in rec['given']:
                rec['given'].append(new)


def _set_paper_orcid(auth, datacite, payload):
    ''' Add an author's ORCID as specified in the paper
        Keyword arguments:
          auth: paper author record
          datacite: True if DataCite record
          payload: author detail record
        Returns:
          None
    '''
    if datacite:
        if 'nameIdentifiers' in auth:
            for nid in auth['nameIdentifiers']:
                if 'nameIdentifier' in nid and 'nameIdentifierScheme' in nid:
                    if nid['nameIdentifierScheme'] == 'ORCID':
                        payload['paper_orcid'] = nid['nameIdentifier'].split("/")[-1]
                        payload['orcid'] = payload['paper_orcid']
                        break
    elif 'ORCID' in auth:
        payload['paper_orcid'] = auth['ORCID'].split("/")[-1]


def _plos_journal_slug(doi):
    ''' Map a PLOS DOI to its journal URL slug (e.g. 10.1371/journal.pone.* ->
        plosone). Unrecognized journal codes fall back to "plosone".
        Keyword arguments:
          doi: PLOS DOI
        Returns:
          PLOS journal URL slug
    '''
    match = re.search(r'journal\.([a-z]+)\.', doi, re.IGNORECASE)
    code = match.group(1).lower() if match else ''
    return PLOS_JOURNALS.get(code, 'plosone')

# ******************************************************************************
# * Callable read functions                                                    *
# ******************************************************************************

def acting_user():
    ''' Determine the login to record on a processing event, or None if the run
        does not appear to be a person's. An unattended run (a nightly sync, a
        Jenkins job) has no operator worth recording, and the service account it
        happens to use is noise, so its events are stored without a user - which
        is how the unattended programs have always written them. Never raises:
        a run that cannot be identified is treated as automated rather than
        being allowed to fail the processing write.
        Keyword arguments:
          None
        Returns:
          Login name, or None for an automated run
    '''
    if any(os.environ.get(var) for var in NONINTERACTIVE_ENV):
        return None
    try:
        user = getpass.getuser()
    except Exception:
        # No passwd entry for this uid. That is what a container handed an
        # arbitrary uid looks like - Jenkins' docker agent passes -u <uid>, and
        # OpenShift assigns one - so it means automated, not broken.
        return None
    if getattr(os, 'getuid', lambda: -1)() == 0:
        return None
    return None if (not user or user.lower() in SERVICE_ACCOUNTS) else user


def add_doi_process(doi, action=None, coll=None, notes=None):
    ''' Append a processing event for a DOI to the given collection. The
        program and version are read from the calling module, and the user (if
        any) from the run itself, so a caller supplies only what is specific to
        the event.
        Keyword arguments:
          doi: DOI
          action: action performed
          coll: collection to append to (the processing collection)
          notes: optional free text describing the event
        Returns:
          None
    '''
    caller_module = inspect.getmodule(inspect.stack()[1][0])
    ver = getattr(caller_module, '__version__', None)
    program = os.path.basename(caller_module.__file__)
    payload = {'action': action,
               'program': program,
               'timestamp': datetime.now().isoformat()}
    if ver is not None:
        payload['version'] = ver
    if notes is not None:
        payload['notes'] = notes
    user = acting_user()
    if user is not None:
        payload['user'] = user
    try:
        coll.update_one({'type': 'doi', 'key': doi},
                        {'$push': {'processes': payload}}, upsert=True)
    except Exception as err:
        raise err


def convert_pubmed(iid, itype='pmid'):
    ''' Convert a PubMed IDs/DOIs
        Keyword arguments:
          iid: input ID
          itype: input type (pmid, pmcid, or doi)
        Returns:
          dictionary containing doi, pmcid, and pmid
    '''
    url = f"{PM_CONVERTER_URL}{itype}&ids={iid}"
    try:
        resp = requests.get(url, timeout=10)
        if not resp:
            return None
    except Exception as err:
        raise err
    data = resp.json()
    if 'records' not in data:
        return None
    return data['records']


def get_abstract(rec):
    ''' Generate an abstract
        Keyword arguments:
          rec: data record
        Returns:
          Abstract
    '''
    if 'DOI' in rec:
        if 'abstract' in rec:
            return rec['abstract']
        if 'Elsevier' in rec.get('publisher', ''):
            els = get_doi_record(rec['DOI'], source='elsevier')
            if els:
                abst = els.get('full-text-retrieval-response',
                               {}).get('coredata', {}).get('dc:description', '')
                if abst:
                    return abst
    if 'descriptions' in rec:
        for desc in rec['descriptions']:
            if 'descriptionType' in desc and desc['descriptionType'] == 'Abstract' \
               and 'description' in desc:
                return desc['description']
    return None


def _flatten_xml_text(node):
    ''' Recursively collect all text from an xmltodict subtree (e.g. Elsevier ce:)
        into one string, including nested inline elements. This preserves text a
        shallow '#text'-only read would drop - funder names, cross-references, and
        search terms embedded in nested elements. Attribute keys ('@...') skipped.
        Keyword arguments:
          node: dict, list, str, or None from xmltodict
        Returns:
          Flattened text string
    '''
    if node is None:
        return ''
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return ' '.join(_flatten_xml_text(n) for n in node)
    if isinstance(node, dict):
        return ' '.join(_flatten_xml_text(v) for k, v in node.items()
                        if not k.startswith('@'))
    return str(node)


def _ack_from_elsevier_xml(doi):
    ''' Acknowledgement text from an Elsevier article's XML

        Elsevier puts it in one of two places: a tail <ce:acknowledgment>, or a
        body <ce:section role="acknowledgement">. Both are taken, and the text
        is gathered with iter() so nested inline markup - funder names,
        cross-references, italicised terms - is preserved rather than only the
        element's direct text.

        The section title ("Acknowledgments") and any label are skipped, or
        every stored acknowledgement would begin with its own heading.
        Keyword arguments:
          doi: DOI
        Returns:
          Acknowledgement text, or '' if the article has none
    '''
    try:
        xmlstr = get_doi_record(doi, source='elsevier', content='xml')
    except Exception as err:
        LLOGGER.warning(f"Elsevier XML unavailable for {doi}: {err}")
        return ''
    if not xmlstr:
        return ''
    try:
        root = ET.fromstring(xmlstr)
    except Exception as err:
        LLOGGER.warning(f"Could not parse Elsevier XML for {doi}: {err}")
        return ''
    skip = ('section-title', 'label')
    elements = list(root.findall('.//{*}acknowledgment'))
    elements += [sec for sec in root.findall('.//{*}section')
                 if sec.get('role') == 'acknowledgement']
    parts = []
    for elem in elements:
        for node in elem.iter():
            local = node.tag.rsplit('}', 1)[-1]
            if node.text and local not in skip:
                parts.append(node.text)
            if node.tail:
                parts.append(node.tail)
    return re.sub(r'\s+', ' ', ' '.join(parts)).strip()


def get_acknowledgements(doi, pmcid=None, elife_rec=None, els_rec=None, pmc_rec=None,
                         plos_rec=None):
    ''' Generate acknowledgements
        Keyword arguments:
          doi: DOI
          pmcid: PubMed Central ID
          elife_rec: eLife record
          els_rec: Elsevier record
          pmc_rec: PubMed Central record
          plos_rec: PLOS full-text record
        Returns:
          (acknowledgement text, source label) tuple; ('', '') if none found
    '''
    acktext = ""
    # Check eLife
    if 'elife' in doi.lower() or elife_rec:
        if not elife_rec:
            elife_rec = get_doi_record(doi, source='elife')
        if elife_rec.get('acknowledgements', ''):
            acklist = []
            for ack in elife_rec['acknowledgements']:
                acklist.append(ack['text'])
            acktext =  ' '.join(acklist)
            if acktext:
                return acktext, 'eLife'
    elif '10.1016' in doi or els_rec:
        # Two shapes, because Elsevier serves two. A caller that already holds a
        # JSON record gets the dict walk below; fetching it ourselves asks for
        # XML instead.
        #
        # The JSON form returns originalText as a flattened STRING for many
        # articles - including openaccess=Full ones - and the dict walk then
        # finds nothing, which the old comment read as "no entitled full text".
        # It is not: the same article in text/xml carries a real
        # <ce:acknowledgment>. All 54 Janelia Elsevier DOIs lacking an
        # acknowledgement came back empty this way, fell through to the PMC
        # backstop, and were refused there as non-OA - twice wrong, since
        # Elsevier had the text and the articles were open access.
        acktext = ''
        if els_rec:
            otext = (els_rec.get('full-text-retrieval-response') or {}).get('originalText')
            article = {}
            if isinstance(otext, dict):
                doc = otext.get('xocs:doc') or {}
                serial = doc.get('xocs:serial-item') or {} if isinstance(doc, dict) else {}
                if isinstance(serial, dict):
                    article = serial.get('article') or {}
            # Gather every acknowledgement region and flatten each RECURSIVELY so
            # nested inline text (funder names, cross-refs, embedded terms) is
            # preserved: body <ce:section role="acknowledgement"> paragraphs plus
            # any tail <ce:acknowledgment>. The old code kept only one paragraph's
            # direct #text, dropping nested text - so funders and embedded terms
            # went missing.
            parts = []
            body = article.get('body') if isinstance(article, dict) else None
            sections = (body.get('ce:sections') or {}).get('ce:section') \
                       if isinstance(body, dict) else None
            if isinstance(sections, dict):
                sections = [sections]
            for sec in sections or []:
                if isinstance(sec, dict) and sec.get('@role') == 'acknowledgement':
                    parts.append(_flatten_xml_text(sec.get('ce:para')))
            tail = article.get('tail') if isinstance(article, dict) else None
            if isinstance(tail, dict) and tail.get('ce:acknowledgment'):
                parts.append(_flatten_xml_text(tail['ce:acknowledgment']))
            acktext = re.sub(r'\s+', ' ', ' '.join(parts)).strip()
        if not acktext:
            acktext = _ack_from_elsevier_xml(doi)
        if acktext:
            return acktext, 'Elsevier'
    elif 'arxiv' in doi.lower():
        # arXiv DataCite DOIs (e.g. 10.48550/arxiv.2401.01234); fetch the
        # acknowledgements from the arXiv HTML render or e-print TeX source.
        arxiv_id = re.sub(r'^10\.48550/arxiv\.', '', doi, flags=re.IGNORECASE)
        acktext = _ack_from_arxiv(arxiv_id)
        if acktext:
            return acktext, 'arXiv'
    elif '10.1371' in doi or plos_rec:
        # PLOS full text is first-party JATS with the same <back><ack> shape as
        # PMC, retrievable per DOI - so we capture the ack without waiting for PMC
        # to ingest the article. A fetch failure (404 for a non-article DOI,
        # network) or a missing ack falls through to the PMC backstop below rather
        # than aborting.
        if not plos_rec:
            try:
                plos_rec = get_doi_record(doi, source='plos')
            except Exception as err:
                LLOGGER.warning(f"PLOS full text unavailable for {doi}: {err}")
                plos_rec = None
        if isinstance(plos_rec, dict):
            ack = ((plos_rec.get('article') or {}).get('back') or {}).get('ack')
            if ack:
                acktext = _parse_pmc_ack(ack)
                if acktext:
                    return acktext, 'PLOS'
    if not (pmcid or pmc_rec):
        try:
            pdict = convert_pubmed(doi, itype='doi')
        except Exception as err:
            print(f"Error converting DOI to PMCID for {doi}: {err}")
            return '', ''
        if pdict and pdict[0].get('pmcid'):
            pmcid = pdict[0]['pmcid'].replace('PMC', '')
    if pmcid and not pmc_rec:
        pmc_rec = get_doi_record(pmcid, source='pmc')
    if pmc_rec:
        if pmc_rec and pmc_rec.get('OAI-PMH', {}).get('GetRecord'):
            edata = pmc_rec['OAI-PMH']['GetRecord']['record']['metadata']
            edata = (edata.get('article', {}).get('back') or {}).get('ack')
            if edata:
                acktext = _parse_pmc_ack(edata)
                if acktext:
                    return acktext, 'PMC'
    return '', ''


def get_affiliations(idrec, rec):
    ''' Add affiliations
        Keyword arguments:
          idrec: record from HHMI's People service
          rec: orcid collection record
        Returns:
          None
    '''
    if idrec:
        if 'affiliations' in idrec and idrec['affiliations']:
            rec['affiliations'] = []
            for aff in idrec['affiliations']:
                if aff['supOrgName'] not in rec['affiliations']:
                    rec['affiliations'].append(aff['supOrgName'])
        # Add ccDescr
        if 'group' not in rec and 'ccDescr' in idrec and idrec['ccDescr']:
            if 'affiliations' not in rec:
                rec['affiliations'] = []
            if idrec['ccDescr'] not in rec['affiliations']:
                rec['affiliations'].append(idrec['ccDescr'])
        # Add supOrgName as a fallback
        if 'supOrgName' in idrec and idrec['supOrgName'] and 'affiliations' not in rec:
            if 'affiliations' not in rec:
                rec['affiliations'] = []
            if idrec['supOrgName'] not in rec['affiliations']:
                rec['affiliations'].append(idrec['supOrgName'])
        # Add managedTeams
        if 'managedTeams' in idrec:
            if 'affiliations' not in rec:
                rec['affiliations'] = []
            for mtr in idrec['managedTeams']:
                if 'supOrgName' in mtr and mtr['supOrgName'] \
                   and mtr['supOrgName'] not in rec['affiliations']:
                    rec['affiliations'].append(mtr['supOrgName'])
    if 'affiliations' in rec:
        rec['affiliations'].sort()


def get_author_counts(tag, year, show, doi_coll, orcid_coll):
    ''' Generate author counts
        Keyword arguments:
          tag: author tag
          year: publication year
          show: journal or all
          doi_coll: dois collection
          orcid_coll: orcid collection
        Returns:
          Author counts dictionary
    '''
    try:
        rows = orcid_coll.find({"affiliations": tag})
    except Exception as err:
        raise err
    author = {}
    for auth in rows:
        k = 'employeeId'
        if not auth.get(k):
            print(f"No employeeId or userIdO365 for {auth}")
            k = '_id'
        author[auth[k]] = auth['family'][0] + ", " + auth['given'][0]
    payload = [{"$unwind": "$jrc_author"},
               {"$match": {"jrc_author": {"$in": list(author.keys())},
                           "jrc_tag.name": tag}},
               {"$group": {"_id": "$jrc_author", "count": {"$sum": 1}}}
              ]
    if year != 'All':
        payload[1]['$match']['jrc_publishing_date'] = {"$regex": "^"+ year}
    if show == 'journal':
        payload[1]['$match']["$or"] = [{"type": "journal-article"}, {"subtype": "preprint"}]
    try:
        rows = doi_coll.aggregate(payload)
    except Exception as err:
        raise err
    counts = {}
    for row in rows:
        counts[author[row['_id']]] = row['count']
    return counts

def parse_elsevier_authors(rec):
    ''' Parse Elsevier authors
        Keyword arguments:
          rec: DOI data record
        Returns:
          Elsevier author affiliation list
    '''
    # Get XML content from Elsevier API
    try:
        xmlstr = get_doi_record(rec['doi'], source='elsevier', content='xml')
    except Exception:
        return None
    if not xmlstr:
        return None
    # Parse the XML string into an element tree
    root = ET.fromstring(xmlstr)
    authors = []
    # Find the head element (using wildcard namespace to handle any namespace)
    head = root.find('.//{*}head')
    if head is None:
        LLOGGER.debug(f"No head element found in the Elsevier XML for {rec['doi']}")
        return None
    # Find the author-group element
    author_group = head.find('{*}author-group')
    if author_group is None:
        return None
    # First, extract all affiliations and create a mapping from ID to textfn
    affiliation_map = {}
    affiliation_elements = head.findall('.//{*}affiliation')
    for aff_elem in affiliation_elements:
        aff_id = aff_elem.get('id', '')
        textfn_elem = aff_elem.find('{*}textfn')
        if aff_id and textfn_elem is not None:
            affiliation_map[aff_id] = textfn_elem.text if textfn_elem.text else ''
    # Find all author elements under author-group
    author_elements = author_group.findall('{*}author')
    if not author_elements:
        print("No author elements found")
        return None
    # Process each author element
    for author_elem in author_elements:
        author_dict = {}
        # Extract attributes
        author_dict['id'] = author_elem.get('id', '')
        author_dict['author-id'] = author_elem.get('author-id', '')
        author_dict['orcid'] = author_elem.get('orcid', '')
        # Extract given name
        given_name = author_elem.find('{*}given-name')
        author_dict['given'] = given_name.text if given_name is not None else ''
        # Extract surname
        surname = author_elem.find('{*}surname')
        author_dict['family'] = surname.text if surname is not None else ''
        # Extract contributor roles
        contributor_roles = []
        for role_elem in author_elem.findall('{*}contributor-role'):
            role_dict = {
                'role_url': role_elem.get('role', ''),
                'role_text': role_elem.text if role_elem.text else ''
            }
            contributor_roles.append(role_dict)
        author_dict['contributor_roles'] = contributor_roles
        # Extract cross-references (affiliations)
        found = False
        for cross_ref_elem in author_elem.findall('{*}cross-ref'):
            refid = cross_ref_elem.get('refid', '')
            cross_ref_dict = {
                'refid': refid,
                'id': cross_ref_elem.get('id', '')
            }
            # Get the superscript text if present
            sup_elem = cross_ref_elem.find('{*}sup')
            if sup_elem is not None:
                cross_ref_dict['sup'] = sup_elem.text if sup_elem.text else ''
            # Add the affiliation name (textfn) if available
            if refid in affiliation_map:
                cross_ref_dict['textfn'] = affiliation_map[refid]
                if 'Janelia' in affiliation_map[refid]:
                    authors.append(affiliation_map[refid])
                    found = True
                    break
        if not found:
            authors.append(False)
    return authors


def get_author_details(rec, coll=None):
    ''' Generate a detailed author list from a DOI record
        Keyword arguments:
          rec: DOI data record
          coll: optional orcid collection
        Returns:
          Detailed author list
    '''
    auth_list = []
    datacite = bool('DOI' not in rec)
    given = 'given'
    family = 'family'
    if datacite:
        given = 'givenName'
        family = 'familyName'
        field = rec['creators']
    # Just use authors and investigators
    #elif rec['type'] == 'peer-review' and 'editor' in rec:
    #    field = rec['editor']
    elif 'author' in rec:
        field = rec['author']
    elif 'project' in rec and 'investigator' in rec['project'][0]:
        field = rec['project'][0]['investigator']
    else:
        return []
    author = field
    seq = 0
    oarec = []
    pubmed_aff = []
    elsevier_aff = None
    if 'Elsevier' in rec.get('publisher', ''):
        elsevier_aff = parse_elsevier_authors(rec)
    # Get OpenAlex data
    if 'doi' in rec:
        oarec = get_doi_record(rec['doi'], coll=None, source='openalex')
    if oarec and 'authorships' in oarec and len(author) == len(oarec['authorships']):
        oarec = oarec['authorships']
    else:
        oarec = []
    # Grab the PubMed record if it's available and we're not using Elsevier
    if rec.get('jrc_pmid') and (elsevier_aff is None or not oarec):
        try:
            pubmed_aff = get_pubmed_affiliations(rec['jrc_pmid'])
            if len(pubmed_aff) != len(author):
                pubmed_aff = []
        except Exception as err:
            # PubMed only ever upgrades a match that other evidence already
            # made, so losing it costs an affiliation on some authors. Raising
            # took the whole author list with it, and with it every page and
            # program that asks for one: an eutils outage turned a DOI page
            # into an error. Degrade instead.
            LLOGGER.warning(f"Could not get PubMed affiliations for "
                            f"{rec['jrc_pmid']}: {err}")
            pubmed_aff = []
    # Generate author details
    for auth in author:
        payload = {}
        _set_paper_orcid(auth, datacite, payload)
        seq += 1
        # Set author name
        if datacite and (given not in auth or not auth[given]) \
           and 'name' in auth and " " in auth['name'] \
           and auth['name'] != 'Janelia Research Campus':
            payload['given'] = auth['name'].split(" ")[0]
            payload['family'] = auth['name'].split(" ")[-1]
        else:
            if family in auth:
                payload['family'] = auth[family].replace('\xa0', ' ')
            elif 'name' in auth:
                payload['name'] = auth['name']
            if given in auth:
                payload['given'] = auth[given].replace('\xa0', ' ')
            else:
                payload['given'] = ''
        if seq == 1 or ('sequence' in auth and auth['sequence'] == 'first'):
            payload['is_first'] = True
        if seq == len(author):
            payload['is_last'] = True
        if 'ORCID' in auth:
            payload['orcid'] = auth['ORCID'].split("/")[-1]
        # Set affiliations
        affiliations = []
        # 1. See if there is an affiliation in Crossref/DataCite
        if auth.get('affiliation', []):
            for aff in auth['affiliation']:
                if datacite:
                    affiliations.append(aff)
                else:
                    if 'name' in aff and aff['name']:
                        affiliations.append(aff['name'])
        if affiliations:
            payload['affiliations'] = affiliations
        # 2. See if there is an affiliation in Elsevier data.
        #    Elsevier matches are treated as gospel.
        if elsevier_aff is not None:
            if elsevier_aff[seq-1]:
                payload['affiliations'] = [elsevier_aff[seq-1]]
                payload['match'] = 'asserted'
                payload['asserted'] = True
                payload['match_notes'] = "Upgraded match to asserted using Elsevier affiliation"
        LLOGGER.debug(f"Payload: {payload}")
        # 3. Update the payload with the OpenAlex author details (and affiliations if necessary)
        if coll is not None:
            try:
                if oarec:
                    _adjust_given_name(payload, oarec[seq-1])
                _add_single_author_jrc(payload, coll)
                if oarec and payload.get('match') != 'asserted' and elsevier_aff is None:
                    _augment_payload(oarec[seq-1], payload)
            except Exception as err:
                raise err
        # 4. If the match is not asserted and we have a PubMed affiliation, use it
        if payload.get('match') != 'asserted' and pubmed_aff and elsevier_aff is None:
            aff = pubmed_aff[seq-1]
            if aff:
                payload['match'] = 'asserted'
                payload['asserted'] = True
                payload['match_notes'] = "Upgraded match to asserted using PubMed affiliation"
                payload['affiliations'] = [aff]
        auth_list.append(payload)
    return [] if not auth_list else auth_list


def get_author_list(rec, orcid=False, style='dis', returntype='text', project_map=None):
    ''' Generate a text author list
        Keyword arguments:
          data: data record
          orcid: generate ORCID links
          style: list style (dis or flylight)
          returntype: return type (text or list)
        Returns:
          Text author list
    '''
    auth_list = []
    datacite = bool('DOI' not in rec)
    given = 'given'
    family = 'family'
    if datacite:
        given = 'givenName'
        family = 'familyName'
        field = rec['creators']
    elif 'type' in rec and rec['type'] == 'peer-review' and 'editor' in rec:
        field = rec['editor']
    elif 'author' in rec:
        field = rec['author']
    elif 'project' in rec and 'investigator' in rec['project'][0]:
        field = rec['project'][0]['investigator']
    else:
        return None
    author = field
    punc = '.' if style == 'flylight' else ''
    for auth in author:
        full = ""
        if (project_map is not None) and given in auth and family in auth:
            full = f"{auth[given]} {auth[family]}"
            try:
                row = project_map.find_one({"name": full})
            except Exception as err:
                raise err
            if not row:
                full = ""
        if not full:
            if given in auth and 'family' in auth:
                initials = auth[given].split()
                first = []
                for gvn in initials:
                    first.append(gvn[0] + punc)
                if style == 'flylight':
                    full = ', '.join([auth[family], ' '.join(first)])
                else:
                    full = ', '.join([auth[family], ''.join(first)])
            elif family in auth:
                full = auth[family]
            elif 'name' in auth:
                full = auth['name']
            else:
                continue
        if 'ORCID' in auth and orcid:
            full = f"<a href='{auth['ORCID']}' target='_blank'>{full}" \
                   + "<img alt='ORCID logo' " \
                   + f"src='{ORCID_LOGO}' width='16' height='16' /></a>"
        auth_list.append(full)
    if not auth_list:
        return None
    if returntype == 'list':
        return auth_list
    last = auth_list.pop()
    if not auth_list:
        return last
    if last[-1] != '.':
        last += '.'
    punc = ' & ' if style == 'flylight' else ', '
    if auth_list:
        return  ', '.join(auth_list) + punc + last
    return None


def get_bibtex(doi):
    ''' Return the BibTeX record for a DOI, from its own registrar. Crossref
        serves it from the content transform endpoint and DataCite from its
        bibtex route, so both registrars are covered - this used to be Crossref
        only, on the grounds that a browser could not reach DataCite's for want
        of an Access-Control-Allow-Origin header, which stopped applying once
        callers moved server-side.
        Keyword arguments:
          doi: DOI
        Returns:
          BibTeX text, or "" if it could not be retrieved
    '''
    if not doi:
        return ""
    if is_datacite(doi):
        url = f"{DATACITE_BIBTEX_URL}{doi}"
    else:
        url = f"{CROSSREF_WORKS_URL}{doi}/transform/application/x-bibtex"
    try:
        resp = requests.get(url, headers={'Accept': 'application/x-bibtex'},
                            timeout=10)
    except Exception:
        return ""
    if resp.status_code != 200:
        return ""
    # As get_citation: HTTP defaults text/* to ISO-8859-1, so an accented author
    # would arrive as mojibake unless the charset is stated.
    if not resp.encoding or 'charset' not in resp.headers.get('content-type', ''):
        resp.encoding = 'utf-8'
    return resp.text.strip()


def _clean_citation(text):
    ''' Tidy a formatted citation from the DOI resolver.
        Three artifacts have to go. The resolver renders a numbered bibliography,
        so an entry arrives as "1.Aaron J, ..." or "[1]F. Bhinderwala ..."; the
        american-medical-association style emits an empty editor placeholder
        (", ed.") for every Crossref DOI, even one whose record carries no editor
        key at all; and DataCite output contains HTML entities and italic tags.
        Keyword arguments:
          text: citation as returned by the resolver
        Returns:
          Cleaned citation
    '''
    text = re.sub(r'^\s*(?:\[\d+\]|\d+\.)\s*', '', text)
    # Only the empty placeholder, which always follows the title's full stop. A
    # genuine editor renders as "Smith J, ed." and is left alone.
    text = text.replace('. , ed. ', '. ')
    text = re.sub(r'<[^>]+>', '', text)
    text = html.unescape(text)
    return re.sub(r'\s+', ' ', text).strip()


def get_citation(doi, style='apa'):
    ''' Return a DOI formatted in one of the CITATION_STYLES, from its own
        registrar's formatter. Works for both registrars, unlike get_bibtex,
        which is Crossref-only. Meant to be called server-side: the formatters
        send no Access-Control-Allow-Origin header, so a browser cannot use them.
        The formatters are rate limited and answer 429 under load, reported as ""
        like any other failure, so callers should fetch on demand rather than
        eagerly.
        Keyword arguments:
          doi: DOI
          style: key from CITATION_STYLES
        Returns:
          Formatted citation, or "" if it could not be retrieved
    '''
    if not doi or style not in CITATION_STYLES:
        return ""
    # Ask each registrar's own formatter rather than going through the doi.org
    # resolver. It is one hop fewer, it splits the rate limit across two hosts,
    # and DataCite's formatter serves the whole CSL style repository where
    # Crossref's serves a subset - "vancouver" and the CSE styles are available
    # for a DataCite DOI but not a Crossref one.
    if is_datacite(doi):
        url = f"{DATACITE_BIBLIOGRAPHY_URL}{doi}"
    else:
        url = f"{CROSSREF_WORKS_URL}{doi}/transform"
    try:
        resp = requests.get(url,
                            headers={'Accept': "text/x-bibliography; "
                                               f"style={CITATION_STYLES[style]}"},
                            timeout=10)
    except Exception:
        return ""
    if resp.status_code != 200:
        return ""
    # HTTP defaults text/* to ISO-8859-1, and requests honours that, so an
    # accented author name would arrive as mojibake unless the charset is
    # stated. Both formatters answer in UTF-8.
    if not resp.encoding or 'charset' not in resp.headers.get('content-type', ''):
        resp.encoding = 'utf-8'
    return _clean_citation(resp.text)


def authorship_gaps(coll, relation='both'):
    ''' Find DOIs credited differently from a linked record for the same work.
        Two records can be linked as a preprint and its published version
        (jrc_preprint) or as versions of one deposit (figshare mints a DOI per
        version, so "...v2" and its stem are one record split in two). Either
        way the two describe the same work, so one crediting an author the other
        does not is a contradiction, not an inference: no affiliation or name
        matching is involved, and the partner record already establishes that
        the person is a Janelian.
        Shared by the /dois_authorship_mismatch report and the tool that applies
        the fix, so that the two cannot disagree about what needs fixing.
        Reads the collection once into a doi -> credited map. The comparisons
        are all DOI-to-DOI, so querying per partner would be thousands of round
        trips for the same answer.
        Keyword arguments:
          coll: dois collection
          relation: 'preprint', 'version', or 'both'
        Returns:
          list of dicts with doi, relation, missing (employee IDs) and partners,
          sorted by DOI. A DOI linked both ways appears once per relation.
    '''
    if relation not in ('preprint', 'version', 'both'):
        raise Exception(f"Unknown relation {relation}")
    credited = {}
    preprints = {}
    try:
        for row in coll.find({}, {"_id": 0, "doi": 1, "jrc_author": 1, "jrc_preprint": 1}):
            credited[row['doi']] = set(row.get('jrc_author') or [])
            if row.get('jrc_preprint'):
                preprints[row['doi']] = row['jrc_preprint'] \
                    if isinstance(row['jrc_preprint'], list) else [row['jrc_preprint']]
    except Exception as err:
        raise err
    gaps = []
    if relation in ('preprint', 'both'):
        for doi, related in preprints.items():
            missing = set()
            partners = set()
            for other in related:
                other = str(other).lower()
                if other not in credited:
                    continue
                gap = credited[other] - credited[doi]
                if gap:
                    missing |= gap
                    partners.add(other)
            if missing:
                gaps.append({'doi': doi, 'relation': 'preprint',
                             'missing': sorted(missing), 'partners': sorted(partners)})
    if relation in ('version', 'both'):
        groups = {}
        for doi in credited:
            stem = doi.rsplit('.v', 1)[0] if re.search(r'\.v\d+$', doi) else doi
            groups.setdefault(stem, set()).add(doi)
        for members in groups.values():
            if len(members) < 2:
                continue
            union = set()
            for doi in members:
                union |= credited[doi]
            for doi in members:
                missing = union - credited[doi]
                if not missing:
                    continue
                partners = {other for other in members
                            if other != doi and credited[other] & missing}
                gaps.append({'doi': doi, 'relation': 'version',
                             'missing': sorted(missing), 'partners': sorted(partners)})
    return sorted(gaps, key=lambda g: (g['doi'], g['relation']))


def _fold_case(text):
    ''' Lowercase a name and strip its accents - what the roster collation
        equates, and so what must be set aside before asking whether a name is
        still outstanding.
        Keyword arguments:
          text: name
        Returns:
          Folded name
    '''
    return ''.join(c for c in unicodedata.normalize('NFKD', str(text))
                   if not unicodedata.combining(c)).lower()


def _fold_name(text):
    ''' Reduce a name to letters, digits and single spaces, without case or
        accents, so that typesetting differences do not distinguish two spellings
        of the same name.
        Keyword arguments:
          text: name
        Returns:
          Folded name
    '''
    text = unicodedata.normalize('NFKD', str(text))
    text = ''.join(c for c in text if not unicodedata.combining(c))
    return re.sub(r'\s+', ' ', re.sub(r'[^a-z0-9]', ' ', text.lower())).strip()


# Names scored per cdist call. 2,000 x a few thousand keys of float32 is tens of MB,
# so the report stays well inside a web worker's memory however long the roster grows.
_CDIST_BLOCK = 2000


def _mismatch_row(name, roster, row, kind, score, dois, registrars=None):  # pylint: disable=too-many-arguments,too-many-positional-arguments
    ''' Build one name_mismatches result row.
        Keyword arguments:
          name: the name as the publisher wrote it
          roster: nearest name on the ORCID roster
          row: that person's record from the orcid collection
          kind: 'punctuation' or 'spelling'
          score: similarity
          dois: DOIs the name appears on
          registrars: registrars those DOIs came from
        Returns:
          dict
    '''
    return {'name': name, 'roster': roster, 'kind': kind, 'score': score,
            'employeeId': row.get('employeeId'), 'alumni': bool(row.get('alumni')),
            'registrars': sorted(registrars or []), 'dois': sorted(dois)}


def name_mismatches(doi_coll, orcid_coll, cutoff=95):
    ''' Find author names on Janelia DOIs that nearly, but not exactly, match
        somebody on the roster.
        An author is only credited when their name resolves against the roster,
        so a name the publisher rendered differently leaves real work
        uncredited, and no amount of affiliation checking recovers it. Two
        kinds turn up, and they want different handling, so each is labelled:
          "punctuation" - identical once case, accents and punctuation are
            folded away, e.g. a U+2010 hyphen for a space, or a newline inside
            the given name. The person is on the roster under this very name.
          "spelling" - genuinely different, e.g. "Joshua T. Dudmann" for
            "Joshua T. Dudman", or a given name that differs ("Steve" for
            "Steven"). These need a person to decide.
        A name the author matcher can already resolve is not reported, or the
        report would send a curator after work that is done: that means an exact
        match, one the collation reaches (case and accents), and one tidy_name
        reaches (a doubled space, a typographic hyphen).
        Keyword arguments:
          doi_coll: dois collection
          orcid_coll: orcid collection
          cutoff: minimum similarity for a "spelling" candidate. 95 by default:
                  a single substitution in a short name scores about 91 -
                  "Michelle Hu" against "Michelle Du" is 90.9 - and those are
                  usually two people rather than one misspelled, so a lower
                  cutoff fills the report with pairs a reader has to reject.
                  95 still catches a genuine typo in a longer name ("Joshua T.
                  Dudmann" for "Joshua T. Dudman" scores just under 97), and
                  takes the list from 366 candidates to 48
        Returns:
          list of dicts with name, roster, kind, score, employeeId, alumni,
          registrars, dois
    '''
    # Imported here rather than at module scope: rapidfuzz and numpy are needed by
    # this one function, and every sync program imports this library. A top-level
    # import would stop them all starting anywhere either is absent - as rapidfuzz
    # was in the API's own environment. numpy comes with cdist's score matrix.
    import numpy as np
    from rapidfuzz import fuzz as rf_fuzz, process as rf_process, utils as rf_utils
    exact = set()
    collated = {}
    folded = {}
    try:
        rows = orcid_coll.find({}, {"given": 1, "family": 1, "employeeId": 1, "alumni": 1})
    except Exception as err:
        raise err
    for row in rows:
        for given in row.get('given') or []:
            for family in row.get('family') or []:
                name = f"{given} {family}".strip()
                exact.add(name)
                collated.setdefault(_fold_case(name), (name, row))
                folded.setdefault(_fold_name(name), (name, row))
    # Keyed by the tidied form as well, since the matcher tidies before looking
    # up and a name it now resolves must not be reported as outstanding.
    tidied = {}
    for key in list(collated):
        tidied.setdefault(_fold_case(tidy_name(key)), collated[key])
    seen = {}
    # Which registrar each outstanding name was seen under, so a report can filter on
    # it without a second pass over the collection
    registrars = {}
    try:
        drows = doi_coll.find({"jrc_author": {"$exists": True}},
                              {"_id": 0, "doi": 1, "author": 1, "creators": 1,
                               "jrc_obtained_from": 1})
    except Exception as err:
        raise err
    for drow in drows:
        for auth in drow.get('author') or drow.get('creators') or []:
            family = auth.get('family') or auth.get('familyName') or ''
            if not family:
                continue
            given = auth.get('given') or auth.get('givenName') or ''
            name = f"{given} {family}".strip()
            if name in exact:
                continue
            # The matcher queries given and family separately, so tidy them the
            # same way rather than the joined string.
            if _fold_case(f"{tidy_name(given)} {tidy_name(family)}".strip()) in tidied:
                continue
            seen.setdefault(name, set()).add(drow['doi'])
            if drow.get('jrc_obtained_from'):
                registrars.setdefault(name, set()).add(drow['jrc_obtained_from'])
    out = []
    keys = list(collated)
    # Whatever the collation or the punctuation fold already answers is settled
    # without scoring; only what is left goes to the fuzzy matcher.
    fuzzy = []
    for name, dois in seen.items():
        if _fold_case(name) in collated:
            # The author matcher's collation already resolves this one.
            continue
        if _fold_name(name) in folded:
            roster, row = folded[_fold_name(name)]
            out.append(_mismatch_row(name, roster, row, 'punctuation', 100.0, dois,
                                     registrars.get(name)))
        else:
            fuzzy.append((name, dois))
    if fuzzy:
        # One vectorised pass rather than a call per name. extractOne re-ran the
        # processor over every choice on every call - 3,701 roster keys x 17,527
        # names - so the choices are processed once here and cdist scores the block
        # in C, across cores where there are cores to use. Measured over the whole
        # collection: 4.0s to 0.27s, identical verdicts for all 17,527 names.
        processed = [rf_utils.default_process(key) for key in keys]
        queries = [rf_utils.default_process(name.lower()) for name, _ in fuzzy]
        for start in range(0, len(queries), _CDIST_BLOCK):
            scores = rf_process.cdist(queries[start:start + _CDIST_BLOCK], processed,
                                      scorer=rf_fuzz.ratio, score_cutoff=cutoff,
                                      workers=-1, dtype=np.float32)
            for offset, row_scores in enumerate(scores):
                best = int(row_scores.argmax())
                score = float(row_scores[best])
                if score < cutoff:
                    continue
                name, dois = fuzzy[start + offset]
                roster, row = collated[keys[best]]
                # Rounded as extractOne's caller used to round it, so the reported
                # similarity is unchanged - uint8 would have flattened 96.3 to 96
                out.append(_mismatch_row(name, roster, row, 'spelling', round(score, 1),
                                         dois, registrars.get(name)))
    return sorted(out, key=lambda r: (r['kind'], -r['score'], r['name']))


def get_citation_count(doi, source='dimensions', datacite=False):
    ''' Return a citation count for a doi
        Keyword arguments:
          doi:: DOI
          source: citation count source (dimensions, elife, oa, openalex, pubmed, wos)
          datacite: True if DataCite record
        Returns:
          Integer citation count
    '''
    if source not in ['dimensions', 'elife', 'oa', 'openalex', 'pubmed', 'wos']:
        raise Exception(f"Unknown citation source {source}")
    try:
        data = None
        if source == 'dimensions':
            data = requests.get(f"{DIMENSIONS_URL}{doi}",
                                timeout=10)
            if not data:
                print(f"No data for {doi} (Dimensions): {data.status_code}")
                return 0, None
            data = data.json()
        elif source == 'elife':
            frag = doi.split('ife.')[-1].split('.')[0]
            data = requests.get(f"{ELIFE_CC_URL}{frag}/citations",
                                timeout=10)
            if not data:
                print(f"No data for {doi} (eLife): {data.status_code}")
                return 0, None
            data = data.json()
        elif source == 'oa':
            data = JRC.call_oa(doi)
        elif source == 'openalex':
            try:
                rec = get_doi_record(doi, coll=None, source='openalex')
                data = get_incoming_citations_openalex(doi, rec)
            except Exception:
                data = None
            if not data and rec.get('cited_by_count'):
                return rec.get('cited_by_count'), None
        elif source == 'pubmed':
            try:
                return len(get_incoming_citations_pubmed(doi, convert=False)), \
                       f"{PUBMED_BASE}{doi}"
            except Exception as err:
                raise err
        elif source == 'wos':
            url = f"{WOS_DOI}{doi}"
            if datacite:
                url = url.replace('WOS', 'DRCI')
            headers = {'X-ApiKey': os.environ['WOS_API_KEY']}
            data = requests.get(url, headers=headers, timeout=10)
            if not data:
                print(f"No data for {doi} (Web of Science): {data.status_code}")
                return 0, None
            data = data.json()
        if not data:
            return 0, None
    except Exception:
        return 0, None
    if source == 'dimensions':
        if 'times_cited' in data:
            link = f"<span class='__dimensions_badge_embed__' data-doi='{doi}' " \
                   + "data-style='small_rectangle'></span><script async " \
                   + "src='https://badge.dimensions.ai/badge.js' charset='utf-8'></script>"
            return data['times_cited'], link
    elif source == 'elife':
        cnt = 0
        link = None
        if data:
            for itm in data:
                if 'citations' in itm:
                    cnt += itm['citations']
        if cnt:
            frag = doi.split('ife.')[-1].split('.')[0]
            link = f"{ELIFE_CC_URL}{frag}/citations"
        return cnt, link
    elif source == 'oa':
        return data['openalex']['cited_by_count'], None
    elif source == 'openalex':
        link = None
        if 'id' in rec:
            link = f"{OA_LANDING}{rec['id'].split('/')[-1]}"
        return len(data), link
    elif source == 'wos':
        if 'hits' in data and len(data['hits']) > 0 and 'citations' in data['hits'][0]:
            hit = data['hits'][0]
            for citation in hit['citations']:
                if citation['db'] in ['DRCI', 'WOS']:
                    link = None
                    if 'links' in hit and 'record' in hit['links']:
                        link = hit['links']['record']
                    return citation['count'], link
    return 0, None


def doi_api_url(doi, source='openalex', content='json'):
    ''' Return the API URL for a DOI
        Keyword arguments:
          doi: DOI (or optional PMID for PubMed, required PMCID for
                    PubMed Central, required Lens ID for lens_patent)
          source: source (arxiv, biorxiv, elife, elsevier, lens_patent, lens_scholar,
                  openalex, plos, pmc, pubmed, springer, unpaywall, wos, zenodo)
          content: content type (json or xml)
        Returns:
          API URL
    '''
    match source:
        case 'arxiv':
            arxiv_id = re.sub(r'^10\.48550/arxiv\.', '', doi, flags=re.IGNORECASE)
            return f"{ARXIV_API}?id_list={arxiv_id}"
        case 'biorxiv':
            return f"{BIOXIV_API}{doi}"
        case 'elife':
            return f"{ELIFE}{doi.split('ife.')[-1].split('.')[0]}"
        case 'elsevier':
            haccept = 'application/json' if content == 'json' else 'text/xml'
            return f"{ELSEVIER_API}{doi}?httpAccept={haccept}"
        case 'lens_patent':
            return f"{LENS_PATENT_API}?token={os.environ['LENS_API_KEY']}" \
                   + f"&query=lens_id:{doi}"
        case 'lens_scholar':
            return f"{LENS_SCHOLAR_API}?token={os.environ['LENS_API_KEY']}" \
                   + f"&query=doi:{doi}"
        case 'openalex':
            if not doi.startswith('https://doi.org/'):
                doi = 'https://doi.org/' + doi
            return f"{OA_API}{doi}"
        case 'plos':
            return f"{PLOS_API}{_plos_journal_slug(doi)}/article/file?id={doi}" \
                   + "&type=manuscript"
        case 'pmc':
            return f"{PMC_XML}{doi}"
        case 'pubmed':
            return f"{PMID_XML}{doi}"
        case 'springer':
            return f"{SPRINGER_API}?q=doi:{doi}&api_key={os.environ['SPRINGER_META_API_KEY']}"
        case 'unpaywall':
            return f"{UNPAYWALL_API}{doi}?email=svirskasr@hhmi.org"
        case 'wos':
            return f"{WOS_DOI}{doi}"
        case 'zenodo':
            return f"{ZENODO_API}{doi.split('.')[-1]}"
        case _:
            return None


def get_doi_record(doi, coll=None, source='mongo', content='json'):
    ''' Return a record from the dois collection or online sources
        Keyword arguments:
          doi: DOI (or optional PMID for PubMed, required PMCID for
                    PubMed Central required Lens ID for lens_patent)
          coll: dois collection
          source: arxiv, biorxiv, elife, elsevier, figshare, lens_patent, lens_scholar,
                  openalex, plos, pmc, pubmed, springer, unpaywall, wos, zenodo
          content: content type (json or xml)
        Returns:
          None
    '''
    if source == 'arxiv':
        try:
            resp = requests.get(doi_api_url(doi, source='arxiv'), timeout=5)
            resp.raise_for_status()
        except Exception as err:
            raise err
        if content == 'xml':
            return resp.text
        return xmltodict.parse(resp.text)
    if source in ('biorxiv', 'elife', 'lens_patent', 'lens_scholar', 'unpaywall'):
        try:
            return requests.get(doi_api_url(doi, source=source),
                                timeout=5).json()
        except Exception as err:
            raise err
    elif source == 'elsevier':
        headers = {'X-ELS-APIKey': os.environ['ELSEVIER_API_KEY']}
        try:
            xmlresp = requests.get(doi_api_url(doi, source=source, content='xml'),
                                   headers=headers,
                                   timeout=5)
            if content == 'xml':
                return xmlresp.text
            return xmltodict.parse(xmlresp.text) #JSON
        except Exception as err:
            raise err
    elif source == 'plos':
        # PLOS serves the full-text article as XML; convert to JSON via
        # xmltodict unless the caller explicitly asked for raw XML. PLOS sends no
        # charset header, so requests defaults resp.text to ISO-8859-1 and mangles
        # UTF-8 (e.g. accented names); parse the raw bytes so the XML declaration
        # drives decoding, and force UTF-8 on the raw-XML path.
        try:
            resp = requests.get(doi_api_url(doi, source=source), headers=PLOS_HEADERS,
                                timeout=5)
            resp.raise_for_status()
        except Exception as err:
            raise err
        if content == 'xml':
            resp.encoding = 'utf-8'
            return resp.text
        return xmltodict.parse(resp.content)
    elif source == 'figshare':
        try:
            response = JRC.call_figshare(doi)
            if response and response[0].get('url'):
                try:
                    response2 = requests.get(response[0]['url'], timeout=5)
                    if response2.status_code == 200:
                        response = response2.json()
                except Exception as err:
                    raise err
            return response
        except Exception as err:
            raise err
    elif source == 'mongo':
        try:
            row = coll.find_one({"doi": doi})
        except Exception as err:
            raise err
        return row
    elif source == 'openalex':
        try:
            row = pyalex.Works().filter(doi=doi).get()
        except Exception as err:
            LLOGGER.warning(f"OpenAlex unavailable for {doi}: {err}")
            return None
        if not row:
            return None
        return row[0]
    elif source in ('pmc', 'pubmed'):
        url = doi_api_url(doi, source=source)
        if source == 'pubmed':
            url += f"&api_key={os.environ['NCBI_API_KEY']}"
        resp = requests.get(url, timeout=5)
        if not resp.ok:
            raise requests.HTTPError(resp.status_code, resp.text)
        if content == 'xml':
            return resp.text
        return xmltodict.parse(resp.text)
    elif source == 'springer':
        try:
            resp = requests.get(doi_api_url(doi, source=source), timeout=5).json()
            return resp
        except Exception as err:
            return None
    elif source == 'wos':
        try:
            headers = {'X-ApiKey': os.environ['WOS_API_KEY']}
            resp = requests.get(doi_api_url(doi, source='wos'), headers=headers, timeout=10)
            resp.raise_for_status()
            return resp.json()
        except Exception as err:
            raise err
    elif source == 'zenodo':
        try:
            headers = {'Authorization': f'Bearer {os.environ["ZENODO_API_KEY"]}'}
            resp = requests.get(doi_api_url(doi, source=source), headers=headers, timeout=5).json()
            return resp
        except Exception as err:
            return None
    return None


def get_dois_by_author(author, coll):
    ''' Get DOIs by author
        Keyword arguments:
          author: record from ORCID collection
          coll: dois collection
        Returns:
          List of DOIs
    '''
    payload = {"$or": [{"author.family": {"$in": author['family']},
                        "author.given": {"$in": author['given']}},
                       {"creators.familyName": {"$in": author['family']},
                        "creators.givenName": {"$in": author['given']}}
                      ]}
    try:
        rows = coll.find(payload, {"doi": 1})
    except Exception as err:
        raise err
    return [row['doi'] for row in rows]


def get_first_last_author_payload(doi):
    ''' Get the first and last author payload for a DOI
        Keyword arguments:
          doi: DOI
        Returns:
          First and last author payload
    '''
    try:
        headers = {"Authorization": f"Bearer {os.environ['DIS_JWT']}"}
        authors = requests.get(f"{DIS_URL}doi/authors/{doi}",
                               headers=headers, timeout=10).json()
    except Exception as err:
        raise err
    first = []
    first_id = []
    last = None
    last_id = None
    for auth in authors['data']:
        if not auth['in_database']:
            continue
        name = ", ".join([auth['family'], auth['given']])
        if 'is_first' in auth and auth['is_first']:
            first.append(name)
            if 'employeeId' in auth and auth['employeeId']:
                first_id.append(auth['employeeId'])
        if 'is_last' in auth and auth['is_last']:
            last = name
            if 'employeeId' in auth and auth['employeeId']:
                last_id = auth['employeeId']
    pset = {}
    if first:
        pset['jrc_first_author'] = first
        if first_id:
            pset['jrc_first_id'] = first_id
    if last:
        pset['jrc_last_author'] = last
        if last_id:
            pset['jrc_last_id'] = last_id
    if pset:
        payload = {"$set": pset}
    else:
        payload = {"$unset": {'jrc_first_author': None, 'jrc_first_id':  None,
               'jrc_last_author': None, 'jrc_last_id': None}}
    LLOGGER.debug(f"First/last payload: {payload}")
    return payload


def get_incoming_citations_openalex(doi, rec=None):
    ''' Get incoming citations for a DOI using OpenAlex
        Keyword arguments:
          doi: DOI
          rec: OpenAlex record (optional)
        Returns:
          List of DOIs
    '''
    if rec is None:
        try:
            rec = get_doi_record(doi, coll=None, source='openalex')
        except Exception as err:
            LLOGGER.warning(f"OpenAlex unavailable for {doi}: {err}")
            return []
    if not rec or 'cited_by_api_url' not in rec or not rec['cited_by_api_url']:
        return []
    base = rec['cited_by_api_url'] + f"&mailto={OPENALEX_EMAIL}&per-page=200&cursor="
    cursor = '*'
    dois = []
    while cursor:
        try:
            resp = requests.get(base + cursor, timeout=10)
            if resp.status_code != 200:
                break
            data = resp.json()
        except Exception as err:
            raise err
        if 'results' not in data or not data['results']:
            break
        for itm in data['results']:
            if 'doi' in itm and itm['doi']:
                adoi = itm['doi'].replace('https://doi.org/', '')
                if adoi == doi:
                    continue
                dois.append(adoi)
        cursor = data['meta']['next_cursor'] if data['meta']['next_cursor'] else None
    if not dois:
        return []
    return dois


def batch_pmcid_conversion(pmcids):
    ''' Convert PMC IDs to DOIs
        Keyword arguments:
          pmcids: list of PMC IDs
        Returns:
          List of DOIs
    '''
    outlist = []
    try:
        recs = convert_pubmed(','.join(pmcids), 'pmcid')
        if not recs:
            return outlist
        for rec in recs:
            if rec and 'doi' in rec:
                outlist.append(rec['doi'])
    except Exception as err:
        raise err
    return outlist


def get_incoming_citations_pubmed(pmid, convert=True):
    ''' Get incoming citations for a DOI using PubMed
        Keyword arguments:
          pmid: PubMed ID
          convert: convert PMC IDs to DOIs if True
        Returns:
          List of DOIs
    '''
    try:
        resp = requests.get(f"{PMC_CITING_WORKS}{pmid}&api_key={os.environ['NCBI_API_KEY']}", timeout=5)
        xmld = xmltodict.parse(resp.text)
    except Exception as err:
        raise err
    if not xmld or 'eLinkResult' not in xmld or 'LinkSet' not in xmld['eLinkResult'] \
        or 'LinkSetDb' not in xmld['eLinkResult']['LinkSet'] \
        or 'Link' not in xmld['eLinkResult']['LinkSet']['LinkSetDb']:
        return []
    if not convert:
        return xmld['eLinkResult']['LinkSet']['LinkSetDb']['Link']
    dois = []
    pmcids = []
    limit = len(xmld['eLinkResult']['LinkSet']['LinkSetDb']['Link'])
    for works in xmld['eLinkResult']['LinkSet']['LinkSetDb']['Link']:
        pmcids.append(works['Id'])
        if len(pmcids) < limit and len(pmcids) < 200:
            continue
        resp = batch_pmcid_conversion(pmcids)
        if resp:
            dois.extend(resp)
        pmcids = []
    if pmcids:
        resp = batch_pmcid_conversion(pmcids)
        if resp:
            dois.extend(resp)
    return dois


def get_incoming_citations(doi, source='openalex'):
    ''' Convenience function to get incoming citations for a DOI
        Keyword arguments:
          doi: DOI (or PMID for PubMed)
          source: citation count source (openalex, pubmed)
        Returns:
          List of DOIs
    '''
    try:
        if source == 'openalex':
            return get_incoming_citations_openalex(doi)
        if source == 'pubmed':
            return get_incoming_citations_pubmed(doi)
    except Exception as err:
        raise err
    return []


def clean_journal_name(name):
    ''' Clean a journal name as a registrar sent it: remove one level of HTML
        entities ("Genes &amp; Development") and collapse whitespace, including line
        breaks inside the name ("ACS Central\nScience"), to single spaces.
        Keyword arguments:
          name: journal name
        Returns:
          Cleaned name (anything that is not a string is returned unchanged)
    '''
    if not isinstance(name, str):
        return name
    return re.sub(r'\s+', ' ', html.unescape(name)).strip()


def get_journal(rec, full=True, name_only=False):
    ''' Generate a journal name
        The name is cleaned with clean_journal_name: registrars send some container
        titles with an HTML entity or a line break still in them, and this is what
        jrc_journal is built from.
        Keyword arguments:
          rec: data record
          full: adds journal and page
          name_only: returns name only (no year)
        Returns:
          Journal name
    '''
    if 'DOI' in rec:
        # Crossref
        if 'container-title' in rec and rec['container-title']:
            journal = rec['container-title'][0]
        elif 'institution' in rec:
            if isinstance(rec['institution'], list):
                journal = rec['institution'][0]['name']
            else:
                journal = rec['institution']['name']
        elif 'short-container-title' in rec and rec['short-container-title']:
            journal = rec['short-container-title'][0]
        elif 'elife' in rec['DOI']:
            journal = 'eLife'
        elif rec['DOI'].startswith('10.21203/'):
            journal = 'Research Square'
        elif 'osf.io' in rec['DOI']:
            journal = 'osf.io'
        elif 'peerj.preprints' in rec['DOI']:
            journal = 'PeerJ'
        elif 'protocols.io' in rec['DOI']:
            journal = 'protocols.io'
        elif 'chemrxiv' in rec['DOI']:
            journal = 'ChemRxiv'
        else:
            return None
        journal = clean_journal_name(journal)
        year = get_publishing_date(rec)
        if year == 'unknown':
            return None
        if name_only:
            return journal
        journal += '. ' + year.split('-')[0]
        if full:
            if 'volume' in rec:
                journal += '; ' + rec['volume']
            if 'page' in rec:
                journal += ': ' + rec['page']
            else:
                journal += ': ' + rec['DOI'].split('/')[-1]
        return journal
    # DataCite
    if rec['doi'].startswith('10.25378/'):
        journal = 'Janelia Research Campus (non-publication)'
    elif rec['doi'].startswith('10.6084/') and rec.get('publisher', '') == 'figshare':
        journal = 'Janelia Research Campus (non-publication)'
    elif rec.get('publisher'):
        # DataCite can send publisher as an object, which is returned unchanged
        journal = clean_journal_name(rec['publisher'])
    else:
        return None
    if name_only:
        return journal
    year = get_publishing_date(rec)
    if year == 'unknown':
        return None
    return f"{journal}. {year.split('-')[0]}"


def get_name_combinations(idrec, rec):
    ''' Add name combinations
        Keyword arguments:
          idrec: record from HHMI's People service
          rec: orcid collection record
        Returns:
          None
    '''
    if idrec:
        for source in ('nameFirst', 'nameFirstPreferred'):
            if source in idrec and idrec[source] and idrec[source] not in rec['given']:
                rec['given'].append(idrec[source])
        for source in ('nameLast', 'nameLastPreferred'):
            if source in idrec and idrec[source] and idrec[source] not in rec['family']:
                rec['family'].append(idrec[source])
        for source in ('nameMiddle', 'nameMiddlePreferred'):
            if source not in idrec or not idrec[source]:
                continue
            for first in rec['given']:
                if ' ' in first:
                    continue
                new = f"{first} {idrec[source][0]}"
                if new not in rec['given']:
                    rec['given'].append(new)
                new += '.'
                if new not in rec['given']:
                    rec['given'].append(new)
    _process_middle_initials(rec)


def get_project_map(coll, inactive=True):
    ''' Get projects from the project_map collection
        Keyword arguments:
          coll: project_map collection
          inactive: include inactive ("doNotUse") entries
        Returns:
          Project mapping dict
    '''
    project = {}
    try:
        rows = coll.find({})
    except Exception as err:
        raise err
    for row in rows:
        if 'doNotUse' in row and row['doNotUse'] and (not inactive):
            continue
        project[row['name']] = row['project']
        if row['project']:
            project[row['project']] = row['project']
    return project


def get_projects_from_dois(dcoll, ocoll=None):
    ''' Get projects from the name field in the dois collection. Note that the count may not
        be accurate due to DataCite inconsistencies.
        Keyword arguments:
          dcoll: dois collection
          ocoll: orcid collection
        Returns:
          Project dict
    '''
    payload =[{"$match": {"author.name": {"$exists": True}}},
              {"$unwind": "$author"},
              {"$match": {"author.name": {"$exists": True},
                          "author.familyName": {"$exists": False}}},
              {"$group": {"_id": "$author.name", "count": {"$sum": 1}}}]
    try:
        rows = dcoll.aggregate(payload)
    except Exception as err:
        raise err
    proj = {}
    for row in rows:
        proj[row['_id']] = row['count']
    payload = [{"$match": {"creators.name": {"$exists": True}}},
               {"$unwind": "$creators"},
               {"$match": {"creators.name": {"$exists": True},
                           "creators.familyName": {"$exists": False}}},
               {"$group": {"_id": "$creators.name", "count": {"$sum": 1}}}]
    try:
        rows = dcoll.aggregate(payload)
    except Exception as err:
        raise err
    for row in rows:
        if row['_id'] in proj:
            proj[row['_id']] += row['count']
        else:
            proj[row['_id']] = row['count']
    if ocoll is None:
        return proj
    for key in sorted(proj.keys()):
        try:
            cnt = ocoll.count_documents({"$or": [{"family": key.split(' ')[-1]},
                                                 {"given": key.split(' ')[-1]}]})
        except Exception as err:
            raise err
        if cnt:
            del proj[key]
    return proj


def get_publishing_date(rec):
    """ Return the publication date
        published:
        published-print:
        published-online:
        posted:
        created:
        Keyword arguments:
          rec: Crossref or DataCite record
        Returns:
          Publication date
    """
    if 'DOI' in rec:
        # Crossref
        for sec in ('published', 'published-print', 'published-online', 'posted', 'created'):
            if sec in rec and 'date-parts' in rec[sec] and len(rec[sec]['date-parts'][0]) == 3:
                arr = rec[sec]['date-parts'][0]
                try:
                    return '-'.join([str(arr[0]), f"{arr[1]:02}", f"{arr[2]:02}"])
                except Exception as err:
                    raise err
    else:
        # DataCite
        if 'dates' in rec:
            for date in rec['dates']:
                if date['dateType'] == 'Submitted':
                    return date['date'].split('T')[0]
                if date['dateType'] == 'Updated':
                    return date['date'].split('T')[0]
        if 'registered' in rec:
            return rec['registered'].split('T')[0]
    return 'unknown'


def get_pubmed_affiliations(pmid):
    ''' Get PubMed affiliations for a PMID
        Keyword arguments:
          pmid: PMID
        Returns:
          List of PubMed affiliations (False for no Janelia affiliation)
    '''
    pubmed_aff = []
    rec = get_doi_record(pmid, source='pubmed')
    if not rec or not rec.get('PubmedArticleSet'):
        return pubmed_aff
    alist = (rec.get('PubmedArticleSet', {}).get('PubmedArticle', {}).get('MedlineCitation', {})
             .get('Article', {}).get('AuthorList', {}).get('Author', []))
    if alist:
        for auth in alist:
            if not auth:
                continue
            try:
                afflist = auth.get('AffiliationInfo', [])
                LLOGGER.debug(afflist)
            except Exception:
                continue
            found = False
            if isinstance(afflist, dict):
                aff = afflist.get('Affiliation', '')
                if 'Janelia' in aff:
                    pubmed_aff.append(aff)
                    found = True
            else:
                for aff in afflist:
                    if isinstance(aff, str):
                        aff = {'Affiliation': aff}
                    if 'Affiliation' not in aff:
                        continue
                    if 'Janelia' in aff['Affiliation']:
                        pubmed_aff.append(aff['Affiliation'])
                        found = True
                        break
            if not found:
                pubmed_aff.append(False)
    return pubmed_aff


def get_single_author_details(rec, coll=None):
    ''' Generate a detail dict for a single author from the orcid collection
        Keyword arguments:
          rec: orcid data record
          coll: optional orcid collection
        Returns:
          Detailed author list
    '''
    payload = rec
    if coll is not None:
        try:
            _add_single_author_jrc(rec, coll)
        except Exception as err:
            raise err
        payload['asserted'] = False
        return payload
    return None



def get_supervisory_orgs(coll=None, full=False):
    ''' Get supervisory organizations from HQ (default) or MongoDB
        Keyword arguments:
          coll: suporg collection object (optional)
          full: return full record (default False)
        Returns:
          Dict of supervisory organizations
    '''
    orgs = {}
    results = {}
    if coll is not None:
        try:
            rows = coll.find({})
        except Exception as err:
            raise err
        for row in rows:
            orgs[row['name']] = {'code': row['code']}
            if 'active' in row:
                orgs[row['name']]['active'] = True
        return orgs
    try:
        resp = requests.get(ORGS_URL, timeout=10)
        if resp.status_code != 200:
            raise Exception(f"Failed to get supervisory organizations: {resp.status_code}")
    except requests.exceptions.SSLError:
        with open("suporgs.json", "r", encoding="utf-8") as fh:
            results = json.load(fh)['result']
    except Exception as err:
        raise err
    try:
        if not results:
            results = resp.json()['result']
    except Exception as err:
        raise err
    for org in results:
        if org['LOCATIONCODE'] and 'Janelia' in org['LOCATIONCODE'] and 'SUPORGCODE' in org:
            orgs[org['SUPORGNAME']] = org if full else org['SUPORGCODE']
    return orgs


def get_title(rec):
    ''' Generate a title
        Keyword arguments:
          data: data record
        Returns:
          Title
    '''
    if 'DOI' in rec:
        # Crossref
        if 'title' in rec and rec['title'] and rec['title'][0]:
            return rec['title'][0].replace("\n", " ")
        return 'No title'
    # DataCite
    if 'titles' in rec and rec['titles'] and 'title' in rec['titles'][0]:
        return rec['titles'][0]['title'].replace("\n", " ")
    return 'No title'


def highlight_acknowledgments(ack, conn):
    ''' Highlight acknowledgments
        Keyword arguments:
          ack: acknowledgment text
          conn: connection to MongoDB
        Returns:
          Highlight HTML
    '''
    matches = {}
    original = ack
    try:
        rows = conn.project_map.find({"doNotUse": {"$ne": True}})
        for row in rows:
            matches[row['name']] = row['project']
        rows = conn.acknowledgements.find({})
        for row in rows:
            matches[row['name']] = row['project']
            matches[row['project']] = row['project']
    except Exception as err:
        raise err
    sorted_matches = dict(sorted(matches.items(), key=lambda k: len(k[1]), reverse=True))
    preamble = r'\s*(?:Janelia|Janelia Research Campus|JRC)?\s*'
    for mtch in sorted_matches:
        rematches = re.finditer(preamble+mtch, ack, flags=re.IGNORECASE)
        for rematch in rematches:
            ack = ack.replace(rematch.group().lstrip(),
                              f"<span style='background-color: green;'>{rematch.group()}</span>")
    if ack != original:
        ack = f"<span style='color:whitesmoke'>{ack}</span>"
    return ack


def is_datacite(doi):
    ''' Determine if a DOI is from DataCite or not.
        Keyword arguments:
          doi: DOI
        Returns:
          True or False
    '''
    doilc = doi.lower()
    if ("/janelia" in doilc or "/arxiv" in doilc or "/d1." in doilc \
                or "/dryad" in doilc or "/micropub.biology" in doilc \
                or "/zenodo" in doilc or "figshare" in doilc):
        return True
    return bool(any(doilc.startswith(prefix) for prefix in DC_PREFIX))


def is_janelia_author(auth, coll, project):
    ''' Determine if an author is a Janelian or not
        Keyword arguments:
          auth: single author record from Crossref or DataCite
          coll: orcid collection
          project: project mapping dict
        Returns:
          Author name (if true) or None
    '''
    # Determine source
    if 'familyName' in auth or 'nameIdentifiers' in auth:
        datacite = True
        family = 'familyName'
        given = 'givenName'
    else:
        datacite = False
        family = 'family'
        given = 'given'
    # Affiliation
    if 'affiliation' in auth:
        for aff in auth['affiliation']:
            if datacite:
                if "Janelia" in aff:
                    return auth['name']
                continue
            if 'name' in aff:
                if "Janelia" in aff['name']:
                    return " ".join([auth[given], auth[family]])
            if 'id' in aff:
                # If there's no name in the record, see if we can process an ROR ID
                for aid in aff['id']:
                    if 'id-type' in aid and aid['id-type'] == 'ROR' \
                       and 'id' in aid and aid['id'].endswith(f"/{JANELIA_ROR}"):
                        return " ".join([auth[given], auth[family]])
    # Project name
    if datacite:
        if family in auth and 'name' in auth and auth['name'] == auth[family]:
            if auth['name'] in project:
                return project[auth['name']]
            return None
        if family not in auth and given not in auth and 'name' in auth:
            if auth['name'] in project:
                return project[auth['name']]
            return None
    elif 'name' in auth:
        if auth['name'] in project:
            return project[auth['name']]
        LLOGGER.error(auth)
        raise Exception(f"Unknown Crossref project: {auth['name']}")
    # Name
    try:
        payload = {"family": auth[family], "given": auth[given]}
    except Exception as err:
        raise Exception(f"Missing name: {auth}") from err
    if "ORCID" in auth:
        payload['orcid'] = auth['ORCID'].split("/")[-1]
    try:
        _add_single_author_jrc(payload, coll)
    except Exception as err:
        LLOGGER.error("Failed _add_single_author_jrc")
        raise err
    if 'in_database' in payload and payload['in_database'] and not payload['alumni']:
        return " ".join([auth[given], auth[family]])
    return None


def is_journal(rec):
    ''' Determine if a resource is a journal article or not
        Keyword arguments:
          rec: DOI record
        Returns:
          True or False
    '''
    # A record cannot be both: Crossref types some SSRN postings as
    # journal-article with no subtype, which would otherwise satisfy the test
    # below as well as is_preprint().
    if is_preprint(rec):
        return False
    # Crossref
    if ('type' in rec) and (rec['type'] == 'journal-article') \
       and (('subtype' not in rec) or (not rec['subtype'])):
        return True
    # DataCite
    if ('types' in rec) and ('resourceTypeGeneral' in rec['types']) \
       and (rec['types']['resourceTypeGeneral'] == 'DataPaper'):
        return True
    return False


# Preprint-server DOI prefixes whose records the registrar sometimes types as
# something else. Crossref types 13 of our SSRN records as journal-article with
# no subtype, and DataCite types 6 of our arXiv records resourceTypeGeneral
# "Text" rather than "Preprint", so the type test alone misses them - which
# blocked add_preprint.py, mislabelled them in the UI, and kept
# update_preprints.py from ever seeing them. A DOI under one of these prefixes
# is a preprint whatever the type says.
#
# Only prefixes a preprint server registers EXCLUSIVELY belong here. 10.2139 is
# SSRN's and 10.48550 is arXiv's, so every DOI beneath them is a posting by
# construction. 10.1101 is deliberately absent: it belongs to Cold Spring Harbor
# Laboratory Press, which registers bioRxiv AND its own journals, and listing it
# would recast 44 CSH Protocols, Genes & Development, Genome Research and
# Learning & Memory articles as preprints.
PREPRINT_PREFIXES = ('10.2139/ssrn', '10.48550/arxiv')


def is_preprint(rec):
    ''' Determine if a resource is a preprint or not
        Keyword arguments:
          rec: DOI record
        Returns:
          True or False
    '''
    # Crossref
    if ('subtype' in rec) and (rec['subtype'] == 'preprint'):
        return True
    # DataCite
    if ('types' in rec) and ('resourceTypeGeneral' in rec['types']) \
       and (rec['types']['resourceTypeGeneral'] == 'Preprint'):
        return True
    # Preprint servers the registrar mistyped
    doi = str(rec.get('doi') or rec.get('DOI') or '').lower()
    return any(doi.startswith(pre) for pre in PREPRINT_PREFIXES)


def is_version(row):
    ''' Check if a DOI is a version
        Keyword arguments:
          row: row from Crossref or DataCite
        Returns:
          True if DOI is a version, False otherwise
    '''
    # eLife DOIs ending in a dot number with relations (Crossref)
    if re.search(r'/elife\.\d+\.\d+$', row['doi']) and 'relation' in row \
       and 'is-version-of' in row['relation']:
        return True
    # protocols.io with relations DOIs with relations (CrossRef)
    if re.search(r'/protocols.io', row['doi']) and 'relation' in row \
       and 'has-version' in row['relation']:
        return True
    # Non-eLife, non-Research Square, non-protocols.io DOIs with relations (Crossref)
    if ('elife' not in row['doi'] and '/protocols.io' not in row['doi'] \
        and '/rs.' not in row['doi']) \
        and 'relation' in row and 'is-version-of' in row['relation']:
        return True
    # figshare DOIs ending in a v number (DataCite). figshare gives each version of an
    # item a DOI of its own (<item>.v1, <item>.v2) beside the item's DOI. Janelia's
    # figshare has a prefix of its own (10.25378/janelia.<n>); an item put on
    # figshare.com itself is under figshare's (10.6084/m9.figshare.<n>). Collections
    # are numbered the same way (janelia.c.<n>, m9.figshare.c.<n>).
    # This is told from the DOI alone: a record cannot say whether the item's own DOI
    # is on file as well.
    if re.search(r'/(?:janelia|m9\.figshare).+\.v\d+$', row['doi']):
        return True
    return False


def short_citation(doi, expanded=False, coll=None):
    ''' Generate a short citation
        Keyword arguments:
          doi: DOI
          expanded: add title, journal, and PMID
        Returns:
          Short citation
    '''
    try:
        if is_datacite(doi):
            rec = {}
            if coll is not None:
                rec = get_doi_record(doi, coll)
            if not rec:
                try:
                    rec = JRC.call_datacite(doi)
                except Exception as err:
                    raise err
                if rec is None or 'data' not in rec:
                    return None
                rec = rec['data']['attributes']
            authors = rec['creators']
        else:
            rec = {}
            if coll is not None:
                try:
                    rec = get_doi_record(doi, coll)
                except Exception as err:
                    raise err
            if not rec:
                try:
                    rec = JRC.call_crossref(doi)
                except Exception as err:
                    raise err
                if rec is None or 'message' not in rec:
                    return None
                rec = rec['message']
            if 'author' in rec:
                authors = rec['author']
            else:
                authors = rec['editor']
    except Exception as err:
        raise err
    pdate = " " + get_publishing_date(rec).split('-')[0]
    if expanded:
        try:
            pmid = JRC.get_pmid(doi)
        except Exception as _:
            pmid = ""
        if pmid:
            pmid = f" <a href='{PUBMED_BASE}{pmid}'>{pmid}</a>"
    else:
        pmid = ""
    jour = ""
    if expanded:
        jour = get_journal(rec, False)
        if jour:
            jour = f" {jour}."
            pdate = ""
        else:
            jour = ""
        ttl = get_title(rec)
        if ttl:
            jour = f" {ttl}.{jour}"
    if is_datacite(doi):
        if 'familyName' not in authors[0]:
            if 'name' in authors[0]:
                authors[0]['familyName'] = authors[0]['name']
            else:
                authors[0]['familyName'] = 'Unknown author'
        if len(authors) > 1:
            return f"{authors[0]['familyName']} et al.{jour}{pdate}{pmid}"
        return f"{authors[0]['familyName']}.{jour}{pdate}{pmid}"
    rec['DOI'] = doi
    for auth in authors:
        if 'family' not in auth or auth['sequence'] != 'first':
            break
        if len(authors) > 1:
            return f"{authors[0]['family']} et al.{jour}{pdate}{pmid}"
        return f"{authors[0]['family']}.{jour}{pdate}{pmid}"
    return None


def single_orcid_lookup(val, coll, lookup_by='orcid'):
    ''' Lookup a single row in the orcid collection
        Keyword arguments:
          val: ORCID or employeeId
          coll: orcid collection
          lookup_by: "orcid" or "employeeId"
        Returns:
          row from collection
    '''
    if lookup_by not in ('orcid', 'employeeId'):
        raise ValueError("Invalid lookup_by in single_orcid_lookup")
    try:
        row = coll.find_one({lookup_by: val})
    except Exception as err:
        raise err
    if row:
        try:
            cnt = coll.count_documents({"given": row['given'], "family": row['family']})
        except Exception as err:
            raise err
        if cnt > 1:
            row['duplicate_name'] = True
    return row


def single_orcid_lookup_name(given, family, coll):
    ''' Lookup a single row in the orcid collection by author name
        Keyword arguments:
          given: given name
          family: family name
          coll: orcid collection
        Returns:
          row from collection
    '''
    payload = {"given": given, "family": family}
    try:
        rows = coll.find(payload).collation(INSENSITIVE)
    except Exception as err:
        raise err
    for row in rows:
        return row


def add_doi_to_process(doi, coll, write=True):
    ''' Add a DOI to the dois_to_process collection
        Keyword arguments:
          doi: DOI
          coll: dois_to_process collection
          write: write to dois_to_process collection
        Returns:
          row ID if written, payload if not. Will return None if DOI is already in collection.
    '''
    try:
        row = coll.find_one({"doi": doi})
    except Exception as err:
        raise err
    if row:
        raise ValueError(f"DOI {doi} already in process collection")
    payload = {"doi": doi,
               "inserted": datetime.today().replace(microsecond=0)}
    if not write:
        return payload
    try:
        result = coll.insert_one(payload)
    except Exception as err:
        raise err
    return result.inserted_id


def add_orcid(eid, coll, given=None, family=None, orcid=None, write=True):
    ''' Add a record to the orcid collection
        Keyword arguments:
          eid: employeeId
          coll: orcid collection
          given: list of given names
          family: list of family names
          orcid: ORCID
          write: write to orcid collection
        Returns:
          New record
    '''
    try:
        row = coll.find_one({"employeeId": eid})
    except Exception as err:
        raise err
    if row:
        raise ValueError(f"EmployeeId {eid} already in orcid collection")
    try:
        resp = JRC.call_people_by_id(eid)
    except Exception as err:
        raise err
    if not resp:
        raise ValueError(f"EmployeeId {eid} is not in the People system")
    LLOGGER.debug(f"People record: {resp}")
    payload = {"employeeId": eid,
               "userIdO365": resp['userIdO365']
              }
    if orcid:
        try:
            oid = coll.find_one({"orcid": orcid})
        except Exception as err:
            raise err
        if oid:
            raise ValueError(f"ORCID {orcid} already in orcid collection")
        payload['orcid'] = orcid
    get_affiliations(resp, payload)
    if not given or not family:
        payload['given'] = []
        payload['family'] = []
    else:
        payload['given'] = given
        payload['family'] = family
    get_name_combinations(resp, payload)
    LLOGGER.debug(f"Payload: {payload}")
    if not write:
        return payload
    try:
        result = coll.insert_one(payload)
    except Exception as err:
        raise err
    payload["_id"] = str(result.inserted_id)
    return payload


def add_orcid_name(lookup_by='employeeId', lookup=None, family=None, given=None,
                   coll=None, write=True):
    ''' Add names to a record in the orcid collection
        Keyword arguments:
          lookup_by: "employeeId" or "orcid"
          lookup: lookup value
          family: list of family names
          given: list of given names
          coll: orcid collection
          write: write record to orcid collection [True]
        Returns:
          Updated record
    '''
    if lookup_by not in ('orcid', 'employeeId'):
        raise ValueError("Invalid lookup_by in add_orcid_name")
    try:
        row = coll.find_one({lookup_by: lookup})
    except Exception as err:
        raise err
    if not row:
        raise ValueError(f"{lookup_by} {lookup} not found in add_orcid_name")
    changes = False
    if family:
        for name in family:
            if name not in row['family']:
                row['family'].append(name)
                changes = True
    if given:
        for name in given:
            if name not in row['given']:
                row['given'].append(name)
                changes = True
    if (not changes) or (not write):
        return None
    payload = {"$set": {'family': row['family'], 'given': row['given']}}
    LLOGGER.debug(f"Payload: {payload}")
    try:
        result = coll.update_one({"_id": row['_id']}, payload)
    except Exception as err:
        raise err
    if hasattr(result, 'matched_count') and result.matched_count:
        try:
            row = coll.find_one({lookup_by: lookup})
        except Exception as err:
            raise err
        return row
    return None


def update_existing_orcid(lookup=None, add=None, coll=None,
                          lookup_by='employeeId', write=True):
    ''' Update a single row in the orcid collection with a new employeeId or ORCID
        Keyword arguments:
          lookup: lookup value
          add: data to insert/update
          lookup_by: "orcid" or "employeeId"
          coll: orcid collection
          write: write record to orcid collection [True]
        Returns:
          row from collection (or None if update was not performed)
    '''
    if lookup_by not in ('orcid', 'employeeId'):
        raise ValueError("Invalid lookup_by in update_existing_orcid")
    try:
        row = coll.find_one({lookup_by: lookup})
    except Exception as err:
        raise err
    if not row:
        raise ValueError(f"{lookup_by} {lookup} not found in update_existing_orcid")
    field = 'employeeId' if lookup_by == 'orcid' else 'orcid'
    payload = {"$set": {field: add}}
    LLOGGER.debug(f"Payload: {payload}")
    if not write:
        return None
    try:
        result = coll.update_one({"_id": row['_id']}, payload)
    except Exception as err:
        raise err
    if hasattr(result, 'matched_count') and result.matched_count:
        try:
            row = coll.find_one({lookup_by: lookup})
        except Exception as err:
            raise err
        return row
    return None


def update_jrc_fields(doi, doi_coll, payload, write=True):
    ''' Update jrc_ fields in a single DOI
        Keyword arguments:
          doi: DOI
          doi_coll: dois collection
          payload: payload to update DOI with
          write: write to dois collection
        Returns:
          None or the number of rows updated
    '''
    if (not doi) or (doi_coll is None) or (not payload):
        raise Exception("Missing arguments in update_jrc_fields")
    try:
        row = doi_coll.find_one({"doi": doi})
    except Exception as err:
        raise err
    if not row:
        raise Exception(f"DOI {doi} not found in update_jrc_fields")
    for key in payload:
        if not key.startswith("jrc_"):
            raise Exception("All fields in payload must start with 'jrc_'")
    if not write:
        return None
    payload = {"$set": payload}
    try:
        result = doi_coll.update_one({"doi": doi}, payload)
    except Exception as err:
        raise err
    return result.matched_count if hasattr(result, 'matched_count') else None


def update_jrc_author_from_doi(doi, doi_coll, orcid_coll, write=True):
    ''' Update jrc_author tag for a single DOI
        Keyword arguments:
          doi: DOI
          doi_coll: dois collection
          orcid_coll: orcid collection
          write: write to dois collection
        Returns:
          list of Janelia authors
    '''
    try:
        row = doi_coll.find_one({"doi": doi})
    except Exception as err:
        raise err
    try:
        authors = get_author_details(row, orcid_coll)
    except Exception as err:
        raise err
    jrc_author = []
    for auth in authors:
        if auth['janelian'] and 'employeeId' in auth and auth['employeeId']:
            jrc_author.append(auth['employeeId'])
    if write:
        if jrc_author:
            payload = {"$set": {"jrc_author": jrc_author}}
        else:
            payload = {"$unset": {"jrc_author": 1}}
        try:
            _ = doi_coll.update_one({"doi": doi}, payload)
        except Exception as err:
            raise err
    return jrc_author
