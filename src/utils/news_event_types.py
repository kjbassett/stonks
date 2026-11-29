"""Event types an article can be tagged with, and the headlines that define them."""

from typing import Dict, List

OTHER_EVENT = "other"

# A few headlines per type. An article takes the type of its closest headline.
EVENT_PROTOTYPES: Dict[str, List[str]] = {
    "earnings_guidance": [
        "Company reports quarterly earnings, beats revenue and EPS estimates",
        "Company misses earnings expectations and cuts full-year guidance",
        "Company raises annual outlook after a strong quarter",
        "Q3 earnings call transcript",
    ],
    "analyst_rating": [
        "Analyst upgrades the stock to buy and raises the price target",
        "Analyst downgrades shares to sell and cuts the price target",
        "Firm initiates coverage with an outperform rating",
    ],
    "merger_acquisition": [
        "Company agrees to acquire a rival in an all-cash deal",
        "Company to be acquired at a premium per share",
        "Merger agreement announced between two companies",
    ],
    "fda_clinical": [
        "FDA approves the company's drug",
        "Phase 3 clinical trial meets its primary endpoint",
        "Company receives an FDA complete response letter",
        "Biotech announces topline trial data",
    ],
    "offering_dilution": [
        "Company announces a public offering of common stock",
        "Company prices a convertible senior notes offering",
        "Registered direct offering and private placement of shares",
    ],
    "buyback_insider": [
        "Board authorizes a share repurchase program",
        "Director buys shares in an insider purchase",
        "CEO sells company stock, SEC Form 4 filing",
        "Form 8.3 disclosure of dealings and holdings",
    ],
    "dividend": [
        "Company declares a quarterly cash dividend",
        "Company raises its dividend",
    ],
    "contract_partnership": [
        "Company wins a multi-year government contract",
        "Company announces a strategic partnership",
        "Company signs a supply agreement with a major customer",
    ],
    "legal_class_action": [
        "Investors who suffered losses are encouraged to contact the law firm before the deadline",
        "Securities class action lawsuit filed on behalf of shareholders",
        "Law firm announces an investigation of possible securities fraud",
    ],
    "executive_change": [
        "Company appoints a new chief executive officer",
        "CFO resigns and the company names an interim replacement",
        "Board of directors names a new chairman",
    ],
    "price_move": [
        "Why the stock is soaring today",
        "Shares fall sharply after the announcement",
        "Stock hits a 52-week high",
    ],
    "market_update": [
        "Stock market today: Dow, S&P 500 and Nasdaq futures",
        "Will the S&P 500 open up or down today?",
    ],
    "market_report": [
        "Global market size to reach billions by 2032 at a CAGR",
        "Industry research report: share, trends and growth forecast",
    ],
    "opinion_listicle": [
        "3 top stocks to buy right now",
        "Is this stock a buy, sell or hold?",
        "Should you invest in this growth stock?",
        "Why this stock could make you a millionaire",
    ],
}

# Every value News.event_type can hold.
EVENT_TYPES = (*EVENT_PROTOTYPES, OTHER_EVENT)
