"""Tell English news titles from translated releases, without a language model."""

import re
import unicodedata

from src.utils.project_utilities import config

ENGLISH_WORDS = frozenset("""
the and of to for with at by from are was were be been has have had will would can could
its it this that these those than not but into over after about our we you your their they
his her which who what how why
""".split())

# Common words in other languages that are not also English words, names or abbreviations
# (so no "de", "la", "sa", "ses", "com", "est": De Beers, LA, Novartis SA, SES, .com, EST).
FOREIGN_WORDS = frozenset("""
le les du des une et pour dans sur avec aux qui cette sont nouvelle nouveau nouvelles annonce
lance dévoile présente leur leurs été être fait entre chez vers à également résultats
ou nos notre afin
der das und mit für zu dem ist ein eine einen auf bei zur zum sich wird werden nicht auch neue
neuen über aus nach gibt bekannt nimmt teil seine ihre sowie durch vom beim
para por una nuevo nueva su sus como más sobre anuncia presenta lanza también año empresa en
uma dos das não parceria mais
della nel gli che è sono anche
het een voor zijn naar nodigt bij wordt ook
og í á við fyrir með och för till på är til som ett att inte frá hefur eru sem
dengan untuk yang dari ini telah akan pada dalam lebih
""".split())

# Accented words hint at another language, but English titles carry them in names (São Paulo),
# so alone they decide only titles without English words.
ACCENTED_WORD_WEIGHT = 0.5
_WORD = re.compile(r"[^\W\d_]+")


def is_english(text: str | None) -> bool:
    """Whether text reads as English. Empty text counts as English.

    Fails non-Latin scripts by ASCII share, and Latin-script languages when their
    common words outweigh English ones.
    """
    if not text:
        return True
    if sum(char.isascii() for char in text) / len(text) < config["news"]["min_ascii_share"]:
        return False
    words = _WORD.findall(unicodedata.normalize("NFKC", text).lower())
    foreign_count = sum(word in FOREIGN_WORDS for word in words)
    english_count = sum(word in ENGLISH_WORDS for word in words)
    foreign_score = foreign_count + ACCENTED_WORD_WEIGHT * sum(not word.isascii() for word in words)
    is_foreign = (
        foreign_score >= config["news"]["min_foreign_score"]
        and foreign_score > english_count
        and (foreign_count > 0 or english_count == 0)
    )
    return not is_foreign
