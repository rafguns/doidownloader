import asyncio
import logging
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import click

from .crawl_delays import CrawlDelays
from .db import prepare_tables
from .doidownloader import DOIDownloader, save_fulltexts_from_dois


async def store_fulltexts(
    dois: list[str], con: sqlite3.Connection, email: str | None, data_dir: Path
) -> None:
    crawl_delays = CrawlDelays(str(data_dir / "robots.txt"))
    async with DOIDownloader(crawl_delays=crawl_delays, email_address=email) as client:
        await save_fulltexts_from_dois(dois, con, client)


@click.command()
@click.argument("dois", nargs=-1)
@click.option(
    "--file",
    "-f",
    "fh",
    type=click.File(),
    help="Plain-text file, where each line contains one DOI",
)
@click.option(
    "--data-dir",
    type=click.Path(file_okay=False, path_type=Path),
    default=Path("."),
    help="Directory for the database, crawl-delay cache and log.",
)
@click.option(
    "--database",
    type=click.Path(path_type=Path),
    default=Path("doi-fulltexts.db"),
    help="SQLite database that will store the downloaded PDFs",
)
@click.option(
    "--email", type=str, help="Email address, which can speed up lookups in Unpaywall"
)
def main(
    dois: list[str], fh: click.File, database: Path, email: str | None, data_dir: Path
) -> None:
    """DOIdownloader: You give it DOIs, it gives you the article PDFs.
    Either supply a list of DOIs as arguments, e.g.:

        python -m doidownloader "10.1057/s41599-024-03044-y" "10.1002/asi.24706"

    Or point to a plain-text file in which each line contains one DOI:

        python -m doidownloader -f dois.txt

    Results are stored in a SQLite database named 'doi-fulltexts.db'.
    To store in another file:

        python -m doidownloader -f dois.txt --database my-database.sqlite

    It is recommended to supply an email address for Unpaywall lookups (see
    https://unpaywall.org/products/api):

        python -m doidownloader -f dois.txt --email youraddress@example.com

    """
    if dois and fh:
        print(  # noqa: T201
            "WARNING: Both a list of DOIs and a file were given. File will be ignored.",
            file=sys.stderr,
        )
    dois = dois or [line.strip() for line in fh]  # pyright: ignore[reportGeneralTypeIssues]
    data_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("doidownloader")
    old_level = logger.level
    with closing(logging.FileHandler(data_dir / "log.txt")) as handler:
        handler.setFormatter(
            logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
        )
        logger.setLevel(logging.DEBUG)
        logger.addHandler(handler)
        try:
            logger.debug("Application start")
            with closing(sqlite3.connect(data_dir / database)) as con:
                prepare_tables(con)
                asyncio.run(store_fulltexts(dois, con, email, data_dir))
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)


if __name__ == "__main__":
    main()
