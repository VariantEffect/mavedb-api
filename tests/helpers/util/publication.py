from datetime import date
from typing import Iterable, Optional, Union

from sqlalchemy.orm import Session

from mavedb.models.experiment import Experiment
from mavedb.models.experiment_set import ExperimentSet
from mavedb.models.score_set import ScoreSet

Record = Union[ScoreSet, Experiment, ExperimentSet]


def _parent(record: Record) -> Optional[Record]:
    return getattr(record, "experiment", None) or getattr(record, "experiment_set", None)


def mark_published(db: Session, record: Record, published_date: Optional[date] = None) -> None:
    """Make a score set, experiment or experiment set public in place, with its parents, as publication does.

    For tests that need a public record without the publish route's new URNs and pipeline. The database refuses
    a public record with no published date, or one under a private parent (#893). Parents that already have a
    date keep it. Staged on the session; the caller commits.
    """
    published_date = published_date or record.published_date or date(2024, 1, 1)
    record.private = False
    record.published_date = published_date
    db.add(record)

    parent = _parent(record)
    while parent is not None:
        parent.private = False
        parent.published_date = parent.published_date or published_date
        parent = _parent(parent)


def fake_publication_fetch(requests_mock, publications: Iterable[dict]) -> None:
    """Answer the publication databases' HTTP requests for each of ``publications`` with a minimal record.

    Each publication is a dict with ``dbName`` (PubMed, bioRxiv, medRxiv or Crossref) and ``identifier``.
    """
    for publication_to_mock in publications:
        if publication_to_mock["dbName"] == "PubMed":
            # minimal xml to pass validation
            requests_mock.post(
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi",
                text=f"""<?xml version="1.0"?>
                <PubmedArticleSet>
                <PubmedArticle>
                    <MedlineCitation>
                    <PMID Version="1">{publication_to_mock["identifier"]}</PMID>
                    <Article>
                        <Journal>
                        <Title>test</Title>
                        <JournalIssue>
                            <PubDate>
                            <Year>1999</Year>
                            </PubDate>
                        </JournalIssue>
                        </Journal>
                        <Abstract>
                        <AbstractText>test</AbstractText>
                        </Abstract>
                    </Article>
                    </MedlineCitation>
                    <PubmedData>
                    <ArticleIdList>
                        <ArticleId IdType="doi">test</ArticleId>
                    </ArticleIdList>
                    </PubmedData>
                </PubmedArticle>
                </PubmedArticleSet>
            """,
            )

            # Since 6 digit PubMed identifiers may also be valid bioRxiv identifiers, the code checks that this isn't also a valid bioxriv ID. We return nothing.
            requests_mock.get(
                f"https://api.biorxiv.org/details/medrxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={"collection": []},
            )

        elif publication_to_mock["dbName"] == "bioRxiv":
            requests_mock.get(
                f"https://api.biorxiv.org/details/biorxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={
                    "collection": [
                        {
                            "title": "test biorxiv",
                            "doi": "test:test:test",
                            "category": "test3",
                            "authors": "",
                            "author_corresponding": "test6",
                            "author_corresponding_institution": "test7",
                            "date": "1999-12-31",
                            "version": "test8",
                            "type": "test9",
                            "license": "test10",
                            "jatsxml": "test11",
                            "abstract": "test abstract",
                            "published": "Preprint",
                            "server": "test14",
                        }
                    ]
                },
            )
        elif publication_to_mock["dbName"] == "medRxiv":
            requests_mock.get(
                f"https://api.biorxiv.org/details/medrxiv/10.1101/{publication_to_mock['identifier']}/na/json",
                json={
                    "collection": [
                        {
                            "title": "test1",
                            "doi": "test2",
                            "category": "test3",
                            "authors": "test4; test5",
                            "author_corresponding": "test6",
                            "author_corresponding_institution": "test7",
                            "date": "1999-12-31",
                            "version": "test8",
                            "type": "test9",
                            "license": "test10",
                            "jatsxml": "test11",
                            "abstract": "test12",
                            "published": "test13",
                            "server": "test14",
                        }
                    ]
                },
            )
        elif publication_to_mock["dbName"] == "Crossref":
            requests_mock.get(
                f"https://api.crossref.org/works/{publication_to_mock['identifier']}",
                json={
                    "status": "ok",
                    "message-type": "work",
                    "message-version": "1.0.0",
                    "message": {
                        "DOI": "10.10/1.2.3",
                        "source": "Crossref",
                        "title": ["Crossref test pub title"],
                        "prefix": "10.10",
                        "author": [
                            {"given": "author", "family": "one", "sequence": "first", "affiliation": []},
                            {"given": "author", "family": "two", "sequence": "additional", "affiliation": []},
                        ],
                        "container-title": ["American Heart Journal"],
                        "abstract": "<jats:title>Abstract</jats:title><jats:p>text test</jats:p>",
                        "URL": "http://dx.doi.org/10.10/1.2.3",
                        "published": {"date-parts": [[2024, 5]]},
                    },
                },
            )
